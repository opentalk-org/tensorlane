//! Fact phases of planning (core-model §5, F1 and F2): what refusals, the coverage decision and a
//! lease's `LeaseState` read, from the catalog and the head cache, never from row data.
//!
//! - The head cache holds each table's head and column names. A round advances the entry of each
//!   table it commits; an edit forgets it. Planning over cached heads reads no store object, so a
//!   warm rerun costs one catalog transaction (docs/requests.md `run.warm`).
//! - A table's lease is skipped when every live fragment has coverage of every column the lease
//!   writes under its op key (`fg_logic::commit::per_row` decides `Covered` from the same rows on a
//!   node).
//! - `LeaseState` is everything a lease's stages read from the catalog at V, in one batched read.

use crate::jobs::ControlError;
use fg_logic::commit::{Decision, per_row};
use fg_logic::ir::{GraphSpec, Name, Node, Selection};
use fg_logic::refuse::{self, Facts, Recorded};
use fg_model::ids::{FileId, Key, TableId};
use fg_model::record::{Coverage, File};
use fg_model::wire::{LeaseState, RunRef};
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::tables::Change;
use fg_store::{objstore::Store, sql};
use lance::deps::datafusion::common::config::Dialect;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

/// A planned job: what runs, what is read, and the fixed input versions.
#[derive(Debug)]
pub struct Plan {
    pub graph: GraphSpec,
    pub selection: Selection,
    /// Each existing table the graph names, with its head at planning.
    pub heads: BTreeMap<String, (TableId, Option<u64>)>,
}

pub async fn plan(
    store: &Store,
    catalog: &Catalog,
    cache: &HeadCache,
    ir: &[u8],
) -> Result<Plan, ControlError> {
    let graph = GraphSpec::decode(ir)?;
    let selection = graph.select();
    let ctx = sql::context(store, catalog).await?;
    let mut facts = Facts::default();
    let mut names = BTreeSet::new();
    for (name, node) in &graph.nodes {
        names.extend(name.table().map(String::from));
        match (name, node) {
            (Name::Writer { source, .. }, _) => drop(names.insert(source.clone())),
            (_, n @ Node::Value { .. }) => names.extend(n.streams().into_iter().map(String::from)),
            (Name::View(v), Node::View { sql, .. }) => {
                let reads = view_reads(&ctx, sql)?;
                names.extend(reads.iter().cloned());
                facts.view_reads.insert(v.clone(), reads);
            }
            _ => {}
        }
    }
    let mut heads = BTreeMap::new();
    for name in names {
        let Some(t) = catalog.table_id(&name).await? else { continue };
        let head = catalog.head(t).await?;
        heads.insert(name.clone(), (t, head));
        for r in catalog.recipes(t).await? {
            facts.columns.insert((name.clone(), r.column_name), Recorded::Computed(r.op_key));
        }
        for c in cache.columns(&ctx, t, &name, head).await? {
            facts.columns.entry((name.clone(), c)).or_insert(Recorded::Input);
        }
    }
    refuse::check(&graph, &selection, &facts)?;
    Ok(Plan { graph, selection, heads })
}

/// The user tables a view's SQL names.
fn view_reads(ctx: &SessionContext, sql: &str) -> Result<BTreeSet<String>> {
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {sql:?}: {e}"));
    let state = ctx.state();
    let statement = state.sql_to_statement(sql, &Dialect::Generic).map_err(|e| bad(&e))?;
    let tables = state.resolve_table_references(&statement).map_err(|e| bad(&e))?;
    let user = tables.iter().filter(|t| t.schema().is_none_or(|s| s != "fg"));
    Ok(user.map(|t| t.table().to_owned()).collect())
}

/// Head and column names per table.
#[derive(Default)]
pub struct HeadCache(Mutex<HashMap<TableId, (u64, BTreeSet<String>)>>);

impl HeadCache {
    /// The columns of `name` at `head`: cached, or read once through the SQL provider.
    pub async fn columns(
        &self,
        ctx: &SessionContext,
        t: TableId,
        name: &str,
        head: Option<u64>,
    ) -> Result<BTreeSet<String>> {
        if let Some((v, cols)) = self.0.lock().unwrap().get(&t)
            && Some(*v) == head
        {
            return Ok(cols.clone());
        }
        let table =
            ctx.table_provider(name).await.map_err(|e| Error::Failed(format!("table {name}: {e}")))?;
        let cols: BTreeSet<String> = table.schema().fields().iter().map(|f| f.name().clone()).collect();
        if let Some(v) = head {
            self.0.lock().unwrap().insert(t, (v, cols.clone()));
        }
        Ok(cols)
    }

    /// A round committed `changes`, moving each table to the head in `heads`.
    pub fn committed(&self, changes: &[Change], heads: &BTreeMap<TableId, u64>) {
        let mut cache = self.0.lock().unwrap();
        for c in changes {
            let (Some((v, cols)), Some(head)) = (cache.get_mut(&c.table), heads.get(&c.table)) else {
                continue;
            };
            *v = *head;
            cols.extend(c.files.iter().flat_map(|f| f.schema.fields().iter().map(|f| f.name().clone())));
        }
    }

    /// An edit or a definition changed `t` outside a round.
    pub fn forget(&self, t: TableId) {
        self.0.lock().unwrap().remove(&t);
    }
}

/// The columns and op keys a lease writes, if it writes only computed columns.
pub fn columns_of(graph: &fg_logic::ir::GraphSpec, names: &[Name]) -> Option<Vec<(String, Key)>> {
    let column = |n: &Name| match (n, graph.nodes.get(n)?) {
        (Name::Column { column, .. }, Node::Column { op, .. }) => Some((column.clone(), op.op_key)),
        _ => None,
    };
    names.iter().map(column).collect()
}

/// Whether every live fragment of a table has coverage of each `(column, op key)`.
pub fn covered(files: &[File], coverage: &[Coverage], columns: &[(String, Key)]) -> bool {
    let fragments = files.iter().filter(|f| f.column_name.is_none()).map(|f| f.id);
    let by: HashMap<(FileId, &str), &Coverage> =
        coverage.iter().map(|c| ((c.fragment, c.column_name.as_str()), c)).collect();
    fragments.into_iter().all(|f| {
        columns.iter().all(|(column, key)| {
            let Some(c) = by.get(&(f, column.as_str())) else { return false };
            let files_read: Vec<FileId> = c.files_read.split(',').filter_map(file_id).collect();
            per_row(Some((c.op_key, &files_read)), &[f], &[*key], None) == Decision::Covered
        })
    })
}

/// `f<n>` as a file id.
fn file_id(name: &str) -> Option<FileId> {
    name.strip_prefix('f')?.parse().ok().map(FileId)
}

/// What the stages of a lease on `table` read at V: the files and recipes of every input, the
/// coverage of the columns it writes, the cache runs of its op keys and the `_id` runs of `table`.
pub async fn lease_state(
    catalog: &Catalog,
    table: TableId,
    heads: &[(String, TableId, Option<u64>)],
    columns: &[(String, Key)],
) -> Result<LeaseState> {
    let mut state = LeaseState::default();
    for (_, t, v) in heads {
        let Some(v) = v else { continue };
        let files = catalog.files(*t, *v).await?;
        if *t == table {
            let run = |f: &File| RunRef { table, file: f.id, tail: f.tail_start..f.tail_end };
            state.id_runs = files.iter().filter(|f| f.column_name.is_none()).map(run).collect();
            let writes: BTreeSet<&str> = columns.iter().map(|c| c.0.as_str()).collect();
            let coverage = catalog.coverage(table).await?.into_iter();
            state.coverage = coverage.filter(|c| writes.contains(c.column_name.as_str())).collect();
        }
        state.files.extend(files);
        state.recipes.extend(catalog.recipes(*t).await?);
    }
    let keys: BTreeSet<Key> = columns.iter().map(|c| c.1).collect();
    for key in keys {
        let run = |f: File| RunRef { table: f.table_id, file: f.id, tail: f.tail_start..f.tail_end };
        state.cache.push((key, catalog.cell_runs(&[key]).await?.into_iter().map(run).collect()));
    }
    Ok(state)
}
