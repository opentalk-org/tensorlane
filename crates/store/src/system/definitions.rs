//! The project's current definitions: each named table and view as the latest job that
//! defined it left it, without the columns whose recipe was removed. They decide
//! `fg.recipes.current`, `fg.ops.current` and the rows of `fg.tables`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::catalog::{Catalog, OpRow, RecipeRow};
use crate::tables::Tables;
use arrow::array::{ArrayRef, ListBuilder, RecordBatch, StringBuilder, StructBuilder, UInt64Array};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result};
use fg_protocol::{GraphSpec, NodeKind, TableSource, WriterRows};

use crate::system::catalog_tables::{strings, times};

/// An op as a definition names it.
#[derive(Clone)]
pub struct OpRef {
    pub name: String,
    pub doc: Option<String>,
}

pub struct Defined {
    /// `editable`, `op` (a yielding op's output) or `view`.
    pub kind: &'static str,
    pub doc: Option<String>,
    /// The op whose yields are its rows.
    pub op: Option<OpRef>,
    /// Computed columns and the ops writing them.
    pub columns: BTreeMap<String, OpRef>,
    /// The tables and views its rows and columns are computed from.
    pub reads: BTreeSet<String>,
    /// The latest job defining it.
    pub job: String,
    pub defined: i64,
    /// What the latest definition of each part reads, and the job that defined it: a later
    /// definition replaces the earlier one's.
    parts: BTreeMap<Part, (BTreeSet<String>, String)>,
    /// The job that set `doc`.
    doc_job: Option<String>,
}

/// A part of a table's definition.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    /// Its rows, from one node.
    Rows,
    /// The rows of one writer (`p.table(name, X)`), by the writer's name.
    Writer(String),
    Column(String),
}

impl Defined {
    /// The names of its current writers.
    pub fn writers(&self) -> impl Iterator<Item = &str> {
        self.parts.keys().filter_map(|p| match p {
            Part::Writer(w) => Some(w.as_str()),
            _ => None,
        })
    }

    /// Whether it reads `table` other than through a writer named after it.
    pub fn reads_besides_writer(&self, table: &str) -> bool {
        self.parts
            .iter()
            .any(|(p, (r, _))| *p != Part::Writer(table.to_string()) && r.contains(table))
    }
}

pub struct Definitions {
    pub tables: BTreeMap<String, Defined>,
    /// Names of ops that wrote a table, a column or a view once and no longer do.
    pub replaced: BTreeSet<String>,
    /// The jobs whose graphs hold a part of a current definition, each with a table it
    /// defines: without them the definitions would change.
    pub jobs: BTreeMap<String, String>,
}

impl Definitions {
    /// Whether each of `ops` (`Catalog::ops`, oldest recording first) is current: the latest
    /// recorded version of its name, unless that name no longer writes what it wrote.
    pub fn ops_current(&self, ops: &[OpRow]) -> Vec<bool> {
        let latest: BTreeMap<&str, &str> = ops
            .iter()
            .map(|o| (o.name.as_str(), o.op_key.as_str()))
            .collect();
        ops.iter()
            .map(|o| !self.replaced.contains(&o.name) && latest[o.name.as_str()] == o.op_key)
            .collect()
    }
}

/// The tables a node reads.
fn reads_of(graph: &GraphSpec, node: &str) -> Vec<String> {
    match graph.node(node).map(|n| &n.kind) {
        Some(NodeKind::Call {
            args, row_table, ..
        }) => args
            .iter()
            .filter_map(|a| a.value.table())
            .chain(row_table.as_deref())
            .map(str::to_string)
            .collect(),
        Some(NodeKind::View { inputs, .. }) => inputs.clone(),
        Some(NodeKind::Of { table, .. }) => vec![table.clone()],
        _ => vec![],
    }
}

fn op_of(graph: &GraphSpec, node: &str) -> Option<OpRef> {
    match &graph.node(node)?.kind {
        NodeKind::Call { op, .. } => graph.op(op).map(|o| OpRef {
            name: o.name.clone(),
            doc: o.doc.clone(),
        }),
        NodeKind::Graph { name, doc, .. } => Some(OpRef {
            name: name.clone(),
            doc: doc.clone(),
        }),
        _ => None,
    }
}

/// The op whose yields fill `table` in the latest job defining it (through `t.of(T)` too),
/// and whether that op or `t.of(T)` declares the row type.
pub async fn yielding_op(catalog: &Catalog, table: &str) -> Result<Option<(String, bool)>> {
    let mut found = None;
    for (_, graph) in catalog.job_graphs().await? {
        let graph: GraphSpec =
            serde_json::from_str(&graph).map_err(|e| Error::Protocol(e.to_string()))?;
        if graph
            .table(table)
            .is_none_or(|t| matches!(t.source, TableSource::Existing))
        {
            continue;
        }
        found = None;
        let mut declared = false;
        let mut name = table.to_string();
        while let Some(node) = graph.table(&name).and_then(|t| match &t.source {
            TableSource::Node { node } => Some(node),
            // A table with writers: the op of its last writer that yields.
            TableSource::Writers { writers } => writers.iter().rev().find_map(|w| match &w.rows {
                WriterRows::Node { node } => Some(node),
                WriterRows::Table { .. } => None,
            }),
            _ => None,
        }) {
            match graph.node(node).map(|n| &n.kind) {
                Some(NodeKind::Of { table, schema, .. }) => {
                    declared |= schema.is_some();
                    name.clone_from(table);
                }
                Some(NodeKind::Call { op, .. }) => {
                    let yields = graph.op(op).is_some_and(|o| o.yield_schema.is_some());
                    found = Some((op.clone(), declared || yields));
                    break;
                }
                _ => break,
            }
        }
    }
    Ok(found)
}

/// Recipes of each column that are its current one: the latest, unless it removes it.
fn current_recipes(recipes: &[RecipeRow]) -> BTreeMap<(&str, &str), &RecipeRow> {
    let mut latest: BTreeMap<(&str, &str), &RecipeRow> = BTreeMap::new();
    for r in recipes {
        let k = (r.table_name.as_str(), r.column.as_str());
        if latest.get(&k).is_none_or(|l| l.defined <= r.defined) {
            latest.insert(k, r);
        }
    }
    latest
}

/// Whether each of `recipes` is its column's current recipe: not removed, and its table not
/// dropped since (`drops`: `Catalog::drops`).
pub fn recipes_current(recipes: &[RecipeRow], drops: &BTreeMap<String, i64>) -> Vec<bool> {
    let current = current_recipes(recipes);
    recipes
        .iter()
        .map(|r| {
            !r.removed()
                && drops.get(&r.table_name).is_none_or(|d| *d < r.defined)
                && current
                    .get(&(r.table_name.as_str(), r.column.as_str()))
                    .is_some_and(|c| std::ptr::eq(*c, r))
        })
        .collect()
}

pub async fn definitions(catalog: &Catalog) -> Result<Definitions> {
    let recipes = catalog.all_recipes().await?;
    let removed: BTreeSet<(&str, &str)> = current_recipes(&recipes)
        .into_iter()
        .filter(|(_, r)| r.removed())
        .map(|(k, _)| k)
        .collect();
    let drops = catalog.drops().await?;
    let submitted: BTreeMap<String, i64> = catalog
        .jobs()
        .await?
        .into_iter()
        .map(|j| (j.id, j.submitted))
        .collect();
    let mut tables: BTreeMap<String, Defined> = BTreeMap::new();
    let mut writers = BTreeSet::new();
    for (job, graph) in catalog.job_graphs().await? {
        let graph: GraphSpec =
            serde_json::from_str(&graph).map_err(|e| Error::Protocol(e.to_string()))?;
        for t in graph.tables.iter().filter(|t| t.named) {
            let (kind, op) = match &t.source {
                TableSource::Existing => {
                    // Reopened by name: its columns join the definition it has.
                    if let Some(d) = tables.get_mut(&t.name) {
                        for c in &t.columns {
                            if let Some(o) = op_of(&graph, &c.node) {
                                writers.insert(o.name.clone());
                                let reads = reads_of(&graph, &c.node).into_iter().collect();
                                d.parts
                                    .insert(Part::Column(c.name.clone()), (reads, job.clone()));
                                d.columns.insert(c.name.clone(), o);
                            }
                        }
                    }
                    continue;
                }
                TableSource::Editable => ("editable", None),
                TableSource::Writers { writers: ws } => {
                    let op = ws.iter().rev().find_map(|w| match &w.rows {
                        WriterRows::Node { node } => op_of(&graph, node),
                        WriterRows::Table { .. } => None,
                    });
                    ("op", op)
                }
                TableSource::Node { node } => match graph.node(node).map(|n| &n.kind) {
                    Some(NodeKind::View { .. }) => {
                        writers.insert(t.name.clone());
                        ("view", None)
                    }
                    _ => ("op", op_of(&graph, node)),
                },
            };
            writers.extend(op.iter().map(|o| o.name.clone()));
            let d = tables.entry(t.name.clone()).or_insert_with(|| Defined {
                kind,
                doc: None,
                op: None,
                columns: BTreeMap::new(),
                reads: BTreeSet::new(),
                job: String::new(),
                defined: 0,
                parts: BTreeMap::new(),
                doc_job: None,
            });
            (d.kind, d.op) = (kind, op);
            if t.doc.is_some() {
                d.doc.clone_from(&t.doc);
                d.doc_job = Some(job.clone());
            }
            d.job.clone_from(&job);
            d.defined = submitted.get(&job).copied().unwrap_or_default();
            match &t.source {
                TableSource::Writers { writers: ws } => {
                    d.parts.remove(&Part::Rows);
                    for w in ws {
                        let reads = match &w.rows {
                            // The copying writers share one node: each reads its own arm.
                            WriterRows::Node { node } => match graph.node(node).map(|n| &n.kind) {
                                Some(NodeKind::View { sources, .. }) if !sources.is_empty() => {
                                    sources
                                        .iter()
                                        .filter(|a| a.name == w.name)
                                        .map(|a| a.table.clone())
                                        .collect()
                                }
                                _ => reads_of(&graph, node),
                            },
                            WriterRows::Table { table, .. } => vec![table.clone()],
                        };
                        let reads = reads.into_iter().filter(|r| *r != t.name).collect();
                        d.parts
                            .insert(Part::Writer(w.name.clone()), (reads, job.clone()));
                    }
                }
                source => {
                    d.parts.retain(|p, _| !matches!(p, Part::Writer(_)));
                    let rows = match source {
                        TableSource::Node { node } => reads_of(&graph, node).into_iter().collect(),
                        _ => BTreeSet::new(),
                    };
                    d.parts.insert(Part::Rows, (rows, job.clone()));
                }
            }
            for c in &t.columns {
                let reads = reads_of(&graph, &c.node).into_iter().collect();
                d.parts
                    .insert(Part::Column(c.name.clone()), (reads, job.clone()));
                if let Some(o) = op_of(&graph, &c.node) {
                    writers.insert(o.name.clone());
                    d.columns.insert(c.name.clone(), o);
                }
            }
        }
    }
    // Editable tables uploaded with no job since: their latest commit defines them.
    let latest = catalog.latest_commits().await?;
    for t in catalog.tables().await? {
        if t.kind != "editable" || t.name.starts_with('_') || tables.contains_key(&t.name) {
            continue;
        }
        let Some(&at) = latest.get(&t.name) else {
            continue;
        };
        tables.insert(
            t.name,
            Defined {
                kind: "editable",
                doc: None,
                op: None,
                columns: BTreeMap::new(),
                reads: BTreeSet::new(),
                job: String::new(),
                defined: at,
                parts: BTreeMap::new(),
                doc_job: None,
            },
        );
    }
    tables.retain(|name, d| drops.get(name).is_none_or(|t| *t < d.defined));
    let mut sources: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for name in tables.keys() {
        let current: BTreeSet<String> = catalog
            .sources(name)
            .await?
            .into_iter()
            .map(|s| s.name)
            .collect();
        if !current.is_empty() {
            sources.insert(name.clone(), current);
        }
    }
    for (name, d) in &mut tables {
        d.columns
            .retain(|c, _| !removed.contains(&(name.as_str(), c.as_str())));
        let columns = &d.columns;
        let current = sources.get(name);
        d.parts.retain(|p, _| match p {
            Part::Rows => true,
            Part::Writer(w) => current.is_some_and(|c| c.contains(w)),
            Part::Column(c) => columns.contains_key(c),
        });
        d.reads = d.parts.values().flat_map(|(r, _)| r).cloned().collect();
        d.reads.remove(name);
    }
    let writing: BTreeSet<&String> = tables
        .iter()
        .flat_map(|(name, d)| {
            let view = (d.kind == "view").then_some(name);
            view.into_iter()
                .chain(d.op.iter().chain(d.columns.values()).map(|o| &o.name))
        })
        .collect();
    let replaced = writers
        .iter()
        .filter(|w| !writing.contains(w))
        .cloned()
        .collect();
    let mut jobs = BTreeMap::new();
    for (name, d) in &tables {
        for job in d
            .parts
            .values()
            .map(|(_, j)| j)
            .chain(&d.doc_job)
            .chain([&d.job])
            .filter(|j| !j.is_empty())
        {
            jobs.entry(job.clone()).or_insert_with(|| name.clone());
        }
    }
    Ok(Definitions {
        tables,
        replaced,
        jobs,
    })
}

fn column_fields() -> Fields {
    Fields::from(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("doc", DataType::Utf8, true),
    ])
}

/// `fg.tables`: one row per named table and view of the current definitions, with its
/// user columns (not `_id`, `_pos`, …) as the latest version stores them (types from its schema) and the ops writing
/// them. Rows and bytes come from the manifest and per-file statistics, never a scan.
pub async fn tables_table(catalog: &Catalog, tables: &Tables) -> Result<RecordBatch> {
    let defs = definitions(catalog).await?;
    let mut columns = ListBuilder::new(StructBuilder::from_fields(column_fields(), 0));
    let (mut rows, mut bytes) = (vec![], vec![]);
    for (name, d) in &defs.tables {
        let stored = tables.latest(name).await?;
        let schema: Vec<(String, String)> = match &stored {
            Some(ds) => ds
                .schema()
                .fields
                .iter()
                .filter(|f| !f.name.starts_with('_'))
                .map(|f| (f.name.clone(), format!("{}", f.data_type())))
                .collect(),
            None => vec![],
        };
        let disk = match stored {
            Some(_) => tables.disk_bytes(name).await?,
            None => None,
        };
        rows.push(disk.as_ref().map(|d| d.rows));
        bytes.push(disk.as_ref().map(|d| d.bytes));
        let mut names: Vec<(String, Option<String>)> =
            schema.into_iter().map(|(n, t)| (n, Some(t))).collect();
        for c in d.columns.keys() {
            if !names.iter().any(|(n, _)| n == c) {
                names.push((c.clone(), None));
            }
        }
        for (column, ty) in names {
            let op = d.columns.get(&column);
            let s = columns.values();
            s.field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(&column);
            s.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_option(ty);
            s.field_builder::<StringBuilder>(2)
                .unwrap()
                .append_option(op.map(|o| o.name.as_str()));
            s.field_builder::<StringBuilder>(3)
                .unwrap()
                .append_option(op.and_then(|o| o.doc.as_deref()));
            s.append(true);
        }
        columns.append(true);
    }
    let ds = &defs.tables;
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("doc", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new(
            "columns",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(column_fields()),
                true,
            ))),
            true,
        ),
        Field::new("rows", DataType::UInt64, true),
        Field::new("bytes", DataType::UInt64, true),
        Field::new("defined_in_job", DataType::Utf8, true),
        Field::new("defined", crate::system::catalog_tables::ts(), true),
        Field::new("project", DataType::Utf8, false),
        Field::new("org", DataType::Utf8, false),
        Field::new(
            "shared",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            false,
        ),
    ]);
    // A project of test mode is named without its organization.
    let key = catalog.project();
    let (org, project) = match key.split_once('.') {
        Some(_) => (crate::auth::org_of(key), crate::auth::project_name(key)),
        None => (crate::auth::LOCAL_ORG, key),
    };
    let shares = catalog.shares().await?;
    let mut shared = ListBuilder::new(StringBuilder::new());
    for name in ds.keys() {
        for o in shares.get(name).into_iter().flatten() {
            shared.values().append_value(o);
        }
        shared.append(true);
    }
    let cols: Vec<ArrayRef> = vec![
        strings(ds.keys().map(|n| Some(n.clone())).collect()),
        strings(ds.values().map(|d| Some(d.kind.to_string())).collect()),
        strings(
            ds.values()
                .map(|d| d.doc.clone().or_else(|| d.op.as_ref()?.doc.clone()))
                .collect(),
        ),
        strings(
            ds.values()
                .map(|d| Some(d.op.as_ref()?.name.clone()))
                .collect(),
        ),
        Arc::new(columns.finish()),
        Arc::new(UInt64Array::from(rows)),
        Arc::new(UInt64Array::from(bytes)),
        strings(
            ds.values()
                .map(|d| (!d.job.is_empty()).then(|| d.job.clone()))
                .collect(),
        ),
        times(ds.values().map(|d| Some(d.defined)).collect()),
        strings(ds.keys().map(|_| Some(project.to_string())).collect()),
        strings(ds.keys().map(|_| Some(org.to_string())).collect()),
        Arc::new(shared.finish()),
    ];
    RecordBatch::try_new(Arc::new(schema), cols).map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recipe(column: &str, version: &str, defined: i64) -> RecipeRow {
        RecipeRow {
            table_name: "t".into(),
            column: column.into(),
            op_key: "k".into(),
            version: version.into(),
            job: None,
            defined,
        }
    }

    #[test]
    fn the_latest_recipe_of_a_column_is_current_unless_it_removes_it() {
        let rs = [
            recipe("a", "v1", 1),
            recipe("a", "v2", 2),
            recipe("b", "v1", 1),
            recipe("b", "deleted-3", 3),
        ];
        assert_eq!(
            recipes_current(&rs, &BTreeMap::new()),
            [false, true, false, false]
        );
        let dropped = BTreeMap::from([("t".to_string(), 2)]);
        assert_eq!(recipes_current(&rs, &dropped), [false, false, false, false]);
    }
}
