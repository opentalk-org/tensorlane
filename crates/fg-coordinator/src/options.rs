//! How a run's options and earlier runs shape its leases: `keep=` rows recorded at planning, each
//! lease's `LeaseOptions` (`follow`, `limit`, the `refresh=` op keys and slices, `index=` columns),
//! and what 1→N ops expanded: `coverage(input, fragment, <Rows name>)` with `files_read =
//! v<Lance version>`, so an unchanged rerun of an expansion makes no lease.

use crate::jobs::{ControlError, Target};
use arrow_array::{ArrayRef, RecordBatch, cast::AsArray};
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec};
use fg_logic::keys;
use fg_model::fleet::ValueRow;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::lease::LeaseOptions;
use fg_model::part::ValueAt;
use fg_model::record::{Coverage, File, Query, Recipe, TableKind};
use fg_model::rpc::{RunOptions, SliceRows, Submit};
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::cast;

/// The options of a lease running `names` on `t`: the run's `follow` and `limit`, its slices, the
/// op keys it refreshes, and `t`'s `index=` columns and `disk_cache=`.
pub(crate) async fn lease_options(
    (store, catalog, t, run): (&Store, &Catalog, TableId, &RunOptions),
    graph: &GraphSpec,
    names: &[Name],
) -> Result<LeaseOptions> {
    let slice = slices(store, catalog, &run.slices, graph, names).await?;
    let refresh = names.iter().filter_map(|n| op_of(graph, n));
    let refresh = refresh.filter(|op| run.refresh.contains(&op.name)).map(|op| op.op_key).collect();
    let table = catalog.tables().await?.into_iter().find(|x| x.id == t);
    let disk_cache = table.as_ref().is_some_and(|x| x.disk_cache);
    let index = table.map(|x| serde_json::from_str(&x.index_cols).unwrap_or_default()).unwrap_or_default();
    let (follow, limit) = (run.follow, run.limit);
    let only = |o: &&OpSpec| run.slices.iter().any(|s| s.op == o.name && s.rows == SliceRows::Only);
    let only = names.iter().filter_map(|n| match graph.nodes.get(n) {
        Some(Node::Column { op, .. }) => Some(op).filter(only).map(|op| op.op_key),
        _ => None,
    });
    let only = only.collect();
    Ok(LeaseOptions { follow, limit, slice, only, index, refresh, disk_cache, ..Default::default() })
}

/// Records `keep=`: the new key of each kept op keeps the key that last wrote its output
/// (`outputs`), and every key that one kept, so the mapping persists into later runs.
pub(crate) async fn keep(
    catalog: &Catalog,
    graph: &GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &RunOptions,
    outputs: &std::collections::BTreeMap<Name, Key>,
) -> Result<()> {
    for name in &selection.run {
        let Some(op) = op_of(graph, name) else { continue };
        let old = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name));
        let (Some(&old), op_key) = (old, op.op_key) else { continue };
        let keep = |kept_key| fg_model::fleet::Keep { op_key, kept_key, defined: crate::jobs::now() };
        let kept: Vec<_> = std::iter::once(old).chain(catalog.keeps(old).await?).map(keep).collect();
        catalog.put(&kept).await?;
    }
    Ok(())
}

/// The rows each `Slice` of an op the lease runs selects, as `LeaseOptions.slice`: the first
/// column of its SQL, as text.
async fn slices(
    store: &Store,
    catalog: &Catalog,
    slices: &[fg_model::rpc::Slice],
    graph: &GraphSpec,
    names: &[Name],
) -> Result<Vec<(Key, Vec<String>)>> {
    let mut out = vec![];
    for name in names {
        let Some(op) = op_of(graph, name) else { continue };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            let params = fg_store::sql::Params::from_json(&slice.params)?;
            let batches = fg_store::sql::query_with(store, catalog, &slice.sql, &params).await?;
            let mut values = vec![];
            for b in batches.iter().filter(|b| b.num_columns() > 0) {
                let text = cast(b.column(0), &arrow_schema::DataType::Utf8)?;
                values.extend(AsArray::as_string::<i32>(&text).iter().flatten().map(String::from));
            }
            out.push((op.op_key, values));
        }
    }
    Ok(out)
}

/// `columns_of`, each recipe as read at the planned heads (K19 `recipe_at`); none while a stream is unstored.
fn read_at(plan: &crate::facts::Plan, names: &[Name]) -> Option<Vec<(String, Key)>> {
    let read = |((c, r), n): ((String, Key), &Name)| {
        let streams =
            keys::streams_at(plan.graph.nodes[n].params().values(), |t| plan.heads.get(t).copied())?;
        Some((c, keys::recipe_at(r, &streams)))
    };
    crate::facts::columns_of(&plan.graph, names)?.into_iter().zip(names).map(read).collect()
}

/// The coverage rows of what a 1→N lease expanded whole.
pub(crate) fn expanded(e: &fg_model::part::Expanded) -> Vec<Coverage> {
    let row = |&fragment| Coverage {
        table_id: e.table,
        fragment,
        column_name: e.name.clone(),
        op_key: e.op_key,
        files_read: format!("v{}", e.version),
        sample: None,
        recipe: e.recipe,
    };
    e.fragments.iter().map(row).collect()
}

/// Whether a lease of 1→N or stream ops (`names` on `t`) has nothing to do: no `refresh=`, its columns
/// covered, each 1→N input expanded at its Lance version now, each stream `resume::returned`.
pub(crate) async fn unchanged(
    catalog: &Catalog,
    plan: &crate::facts::Plan,
    (t, names): (TableId, &[Name]),
    run: &RunOptions,
) -> Result<bool> {
    let graph = &plan.graph;
    let (mut columns, mut rows_ops, mut emptied) = (vec![], 0, false);
    for name in names {
        let (rows, op, constants, over, params) = match (name, graph.nodes.get(name)) {
            (
                Name::Rows(rows),
                Some(Node::Rows { op, constants, over: Some(over), by: None, params, .. }),
            ) => (rows, op, constants, over, params),
            (Name::Writer { source, .. }, _) if names.contains(&Name::Rows(source.clone())) => continue,
            (Name::Rows(_), Some(node @ Node::Rows { op, over: None, by: None, .. })) => {
                // A loop member's chain is under its own table; it reads the other members' as they grow.
                let own = |n| fg_logic::loops::output_table(graph, n);
                let loop_tables: Vec<&str> = names.iter().filter_map(own).collect();
                let outside =
                    node.streams().into_iter().filter(|s| loop_tables.len() < 2 || !loop_tables.contains(s));
                let at = catalog.table_id(own(name).unwrap_or_default()).await?.unwrap_or(t);
                let (outside, mut done) = (outside.collect::<Vec<_>>(), false);
                for k in std::iter::once(op.op_key).chain(catalog.keeps(op.op_key).await?) {
                    done = done || crate::resume::returned(catalog, (at, k, run.limit), &outside).await?;
                }
                if !done || refreshes(graph, std::slice::from_ref(name), run) {
                    return Ok(false);
                }
                rows_ops += 1;
                continue;
            }
            (Name::Column { .. }, Some(Node::Column { .. })) => {
                let Some(read) = read_at(plan, std::slice::from_ref(name)) else { return Ok(false) };
                columns.extend(read);
                continue;
            }
            _ => return Ok(false),
        };
        rows_ops += 1;
        let refreshed = run.refresh.contains(&op.name) || run.slices.iter().any(|s| s.op == op.name);
        let Some(input) = catalog.table_id(over).await?.filter(|_| !refreshed) else { return Ok(false) };
        let Some(head) = catalog.head(input).await? else { return Ok(false) };
        let lance = crate::facts::lance(catalog, &[(over.clone(), input, Some(head))]).await?;
        let Some(&(_, lance)) = lance.first() else { return Ok(false) };
        let kept = catalog.keeps(op.op_key).await?;
        let binding = fg_logic::keys::binding(params.values());
        let streams = keys::streams_at(params.values(), |t| plan.heads.get(t).copied());
        let Some(streams) = streams else { return Ok(false) };
        let recipe = |k: &Key| keys::recipe_at(keys::recipe_key(k, &constants.0, &binding), &streams);
        let accepted: Vec<Key> = std::iter::once(&op.op_key).chain(&kept).map(recipe).collect();
        let (coverage, at) = (catalog.coverage(input).await?, format!("v{lance}"));
        let done = |f: &FileId| {
            let mine = |c: &&Coverage| c.fragment == *f && &c.column_name == rows && c.files_read == at;
            coverage.iter().filter(mine).any(|c| accepted.contains(&c.recipe))
        };
        let parents: Vec<File> =
            catalog.files(input, head).await?.into_iter().filter(|f| f.column_name.is_none()).collect();
        emptied |= parents.is_empty();
        if !parents.iter().all(|f| done(&f.id)) {
            return Ok(false);
        }
    }
    let Some(head) = (rows_ops > 0).then_some(catalog.head(t).await?.unwrap_or(0)) else { return Ok(false) };
    let files = catalog.files(t, head).await?;
    let stale = emptied && files.iter().any(|f| f.column_name.is_none()); // children of deleted parents
    let (coverage, recipes) = (catalog.coverage(t).await?, catalog.recipes(t).await?);
    Ok(!stale && crate::facts::covered(&files, &coverage, &columns, &recipes))
}

/// Whether column `r` (of a table at `head`) was computed by `limit=` runs only: its recipe's job
/// ran with a limit, and some live fragment lacks the column's coverage.
pub(crate) async fn sampled(catalog: &Catalog, r: &Recipe, head: Option<u64>) -> Result<bool> {
    let (Some(job), Some(head)) = (r.job, head) else { return Ok(false) };
    if crate::resume::limit(catalog, job).await?.is_none() {
        return Ok(false);
    }
    let files = catalog.files(r.table_id, head).await?;
    let (coverage, recipes) = (catalog.coverage(r.table_id).await?, catalog.recipes(r.table_id).await?);
    Ok(!crate::facts::covered(&files, &coverage, &[(r.column_name.clone(), r.recipe)], &recipes))
}

/// The op key that last expanded each 1→N op's input (`Rows` name → key), from the coverage it
/// recorded: what `keep=` keeps.
pub(crate) async fn expanded_by(catalog: &Catalog, graph: &GraphSpec) -> Result<Vec<(Name, Key)>> {
    let mut out = vec![];
    for (name, node) in &graph.nodes {
        let (Name::Rows(rows), Node::Rows { over: Some(over), .. }) = (name, node) else { continue };
        let Some(t) = catalog.table_id(over).await? else { continue };
        let coverage = catalog.coverage(t).await?;
        let last = coverage.iter().filter(|c| &c.column_name == rows).max_by_key(|c| c.fragment);
        out.extend(last.map(|c| (name.clone(), c.op_key)));
    }
    Ok(out)
}

/// The op of node `n`, if it runs one.
pub(crate) fn op_of<'g>(graph: &'g GraphSpec, n: &Name) -> Option<&'g OpSpec> {
    match graph.nodes.get(n) {
        Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => Some(op),
        _ => None,
    }
}

/// Whether `refresh=` (whole or sliced) names an op among `names`: its lease runs although covered.
pub(crate) fn refreshes(graph: &GraphSpec, names: &[Name], run: &RunOptions) -> bool {
    let op = |n: &Name| op_of(graph, n).map(|o| o.name.as_str());
    let named = |o: &str| run.refresh.iter().any(|r| r == o) || run.slices.iter().any(|s| s.op == o);
    names.iter().filter_map(op).any(named)
}

/// `submit` with each target column it names but does not define filled from its current recipe's
/// defining job (IR node and bundle), and with `indexes::writers`. A run whose ops come from two
/// bundles (its own and a stored recipe's) is refused naming the column.
pub(crate) async fn stored_recipes(catalog: &Catalog, submit: &Submit) -> Result<Option<Submit>> {
    use fg_logic::ir::Target;
    let mut graph = GraphSpec::decode(&submit.ir)?;
    let mut missing = vec![];
    for target in &graph.targets {
        let Target::Column { table, column } = target else { continue };
        let name = Name::Column { table: table.clone(), column: column.clone() };
        missing.extend((!graph.nodes.contains_key(&name)).then(|| (name, table.clone(), column.clone())));
    }
    let own = graph.nodes.values().any(|n| !matches!(n, Node::Writer { .. } | Node::View { .. }));
    let mut filled = submit.clone();
    if !crate::indexes::writers(catalog, &mut graph, &mut filled.meta).await? && missing.is_empty() {
        return Ok(None);
    }
    let mut bundle = own.then(|| submit.meta.bundle.clone());
    for (name, table, column) in missing {
        let undefined = || Error::Invalid(format!("column {table}.{column} has no recipe to run"));
        let t = catalog.table_id(&table).await?.ok_or_else(undefined)?;
        let job = catalog.recipes(t).await?.into_iter().find(|r| r.column_name == column).and_then(|r| r.job);
        let job = catalog.job(job.ok_or_else(undefined)?).await?.ok_or_else(undefined)?;
        let node = GraphSpec::decode(job.ir.as_deref().unwrap_or_default().as_bytes())?.nodes.remove(&name);
        graph.nodes.insert(name, node.ok_or_else(undefined)?);
        if bundle.get_or_insert_with(|| job.bundle.clone()) != &job.bundle {
            let id = job.id;
            return Err(Error::Invalid(format!(
                "column {table}.{column} runs the code of {id}; define its op here to run it with this code"
            )));
        }
    }
    (filled.ir, filled.meta.bundle) = (graph.encode(), bundle.flatten());
    Ok(Some(filled))
}

impl crate::Shared {
    /// The editable tables the job lists (a selected column does not list its table), with their
    /// heads at `plan`: edits to them while the job runs reach its outputs (`groups::caught_up`).
    pub(crate) async fn editable(
        &self,
        plan: &crate::facts::Plan,
        targets: &[Target],
    ) -> Result<Vec<(TableId, u64)>> {
        let tables = self.catalog.tables().await?;
        let editable = |t: TableId| tables.iter().any(|x| x.id == t && x.kind == TableKind::Editable);
        let listed = |x: &&Target| plan.graph.targets.contains(&fg_logic::ir::Target::Table(x.table.clone()));
        let heads = targets.iter().filter(listed);
        let heads = heads.filter_map(|x| plan.heads.get(&x.table).and_then(|h| Some((h.0, h.1?))));
        Ok(heads.filter(|h| editable(h.0)).collect())
    }

    /// The output table of `names`: a view's, writers' or a value's own (it reads none) is created
    /// on first use; a column's or a value's input exists.
    pub(crate) async fn output(&self, table: &str, names: &[Name], graph: &GraphSpec) -> Result<TableId> {
        let own =
            |n: &Name| matches!(graph.nodes.get(n), Some(v @ Node::Value { .. }) if v.streams().is_empty());
        match names.iter().find(|n| !matches!(n, Name::Column { .. } | Name::Value(_)) || own(n)) {
            Some(Name::View(_)) => self.blocks.table(table, TableKind::View).await,
            Some(_) => self.blocks.table(table, TableKind::Op).await,
            None => self.table(table).await,
        }
    }
}

impl crate::Shared {
    /// Claims the columns `job` defines; a running job defining one with other code refuses it.
    pub(crate) fn claim(&self, job: JobId, targets: &[Target]) -> Result<(), ControlError> {
        let mut claims = self.claims.lock().unwrap();
        let all = || targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also));
        for t in all() {
            for (column, key, ..) in &t.recipes {
                if let Some((other, k)) = claims.get(&(t.t, column.clone()))
                    && k != key
                {
                    let column = format!("{}.{column}", t.table);
                    return Err(ControlError::RecipeConflict { column, job: *other });
                }
            }
        }
        for t in all() {
            for (column, key, ..) in &t.recipes {
                claims.insert((t.t, column.clone()), (job, *key));
            }
        }
        Ok(())
    }
}

/// The committed value `name` as stored: its column with its field (the codec's tag).
pub(crate) async fn stored_value(
    s: &crate::Shared,
    name: &str,
) -> Result<Option<(arrow_schema::Field, ArrayRef)>> {
    use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
    let q = Query { filter: Some("name = ?".into()), binds: vec![name.into()], ..Default::default() };
    let Some(row) = s.catalog.rows::<ValueRow>(q).await?.into_iter().next() else { return Ok(None) };
    let bytes = match (row.inline, &row.blob) {
        (Some(inline), _) => fg_deps_dylib::fg_deps::bytes::Bytes::from(inline),
        (None, blob) => {
            let blob = blob.as_deref().ok_or_else(|| Error::Corrupt(format!("value {name}")))?;
            let span = fg_model::formats::blob_span(&s.blob_info(blob).await?.at);
            fg_store::blobs::read(&s.store, span, 0..span.len).await?
        }
    };
    let mut read = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    let batch = read.next().ok_or_else(|| Error::Corrupt(format!("value {name}: no rows")))??;
    let i = batch.schema().index_of("value").map_err(|_| Error::Corrupt(name.into()))?;
    Ok(Some((batch.schema().field(i).clone(), batch.column(i).clone())))
}

/// The value `name` through its field path `fields` (`p.get`).
pub(crate) async fn value(s: &crate::Shared, name: &str, fields: &[String]) -> Result<RecordBatch> {
    let (_, mut value) =
        stored_value(s, name).await?.ok_or_else(|| Error::NotFound(format!("value {name}")))?;
    for f in fields {
        let field = value.as_struct_opt().and_then(|s| s.column_by_name(f)).cloned();
        value = field.ok_or_else(|| Error::Invalid(format!("value {name} has no field {f}")))?;
    }
    Ok(RecordBatch::try_from_iter([("value", value)])?)
}

/// The catalog row of value record `v` a part of `job` names.
pub(crate) fn value_row(v: &fg_model::part::ValueRecord, job: JobId) -> ValueRow {
    let (name, op_key, call_key) = (v.name.clone(), v.op_key, v.call_key);
    let (blob, inline) = match &v.value {
        ValueAt::Blob(hash) => (Some(hash.clone()), None),
        ValueAt::Inline(bytes) => (None, Some(bytes.0.clone())),
    };
    let committed = crate::jobs::now();
    ValueRow { project_id: 1, name, op_key, call_key, blob, inline, job, committed }
}

impl crate::Shared {
    /// Whether target `(t, names)` is unchanged, or every column it computes covers the table.
    pub(crate) async fn settled(
        &self,
        plan: &crate::facts::Plan,
        (t, names): (TableId, &[Name]),
        heads: &[(String, TableId, Option<u64>)],
        run: &RunOptions,
    ) -> Result<bool> {
        if unchanged(&self.catalog, plan, (t, names), run).await? {
            return Ok(true);
        }
        let columns = read_at(plan, names);
        let head = heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
        let (Some(columns), Some(head)) = (columns, head) else { return Ok(false) };
        let files = self.catalog.files(t, head).await?;
        let (coverage, recipes) = (self.catalog.coverage(t).await?, self.catalog.recipes(t).await?);
        Ok(!refreshes(&plan.graph, names, run)
            && crate::facts::covered(&files, &coverage, &columns, &recipes))
    }
}
