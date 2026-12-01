//! How a run's options and earlier runs shape its leases: `keep=` rows recorded at planning, each
//! lease's `LeaseOptions` (`follow`, `limit`, the `refresh=` op keys and slices, `index=` columns),
//! and what 1→N ops expanded: `coverage(input, fragment, <Rows name>)` with `files_read =
//! v<Lance version>`, so an unchanged rerun of an expansion makes no lease.

use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::Result;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::record::Coverage;
use fg_store::catalog::Catalog;
use fg_store::objstore::Store;

/// The options of a lease running `names` on `t`: the run's `follow` and `limit`, its slices, the
/// op keys it refreshes, and `t`'s `index=` columns.
pub(crate) async fn lease_options(
    (store, catalog, t, run): (&Store, &Catalog, TableId, &fg_model::rpc::RunOptions),
    graph: &GraphSpec,
    names: &[Name],
) -> Result<fg_model::lease::LeaseOptions> {
    let slice = slices(store, catalog, &run.slices, graph, names).await?;
    let refresh = names.iter().filter_map(|n| match graph.nodes.get(n) {
        Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => Some(op),
        _ => None,
    });
    let refresh = refresh.filter(|op| run.refresh.contains(&op.name)).map(|op| op.op_key).collect();
    let table = catalog.tables().await?.into_iter().find(|x| x.id == t);
    let index = table.map(|x| serde_json::from_str(&x.index_cols).unwrap_or_default()).unwrap_or_default();
    let (follow, limit) = (run.follow, run.limit);
    Ok(fg_model::lease::LeaseOptions { follow, limit, slice, index, refresh, ..Default::default() })
}

/// Records `keep=`: the new key of each kept op keeps the key that last wrote its output
/// (`outputs`), and every key that one kept, so the mapping persists into later runs.
pub(crate) async fn keep(
    catalog: &Catalog,
    graph: &GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &fg_model::rpc::RunOptions,
    outputs: &std::collections::BTreeMap<Name, Key>,
) -> Result<()> {
    use fg_logic::ir::Node;
    for name in &selection.run {
        let op = match graph.nodes.get(name) {
            Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => op,
            _ => continue,
        };
        let Some(&old) = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name))
        else {
            continue;
        };
        let keep =
            |kept_key| fg_model::fleet::Keep { op_key: op.op_key, kept_key, defined: crate::jobs::now() };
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
        let op = match graph.nodes.get(name) {
            Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => op,
            _ => continue,
        };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            let params = crate::control::params(&slice.params)?;
            let batches = fg_store::sql::query_with(store, catalog, &slice.sql, &params).await?;
            let mut values = vec![];
            for b in batches.iter().filter(|b| b.num_columns() > 0) {
                let text = lance::deps::datafusion::arrow::compute::cast(
                    b.column(0),
                    &arrow_schema::DataType::Utf8,
                )?;
                values.extend(
                    arrow_array::cast::AsArray::as_string::<i32>(&text).iter().flatten().map(String::from),
                );
            }
            out.push((op.op_key, values));
        }
    }
    Ok(out)
}

/// The coverage rows of what a 1→N lease expanded whole.
pub(crate) fn expanded(e: &fg_model::part::Expanded) -> Vec<fg_model::record::Coverage> {
    let row = |&fragment| fg_model::record::Coverage {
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

/// Whether a lease of 1→N ops (`names` on `t`: the ops, their writers and columns of `t`) has
/// nothing to do: every live fragment of each input was expanded under the op's recipe or one it
/// keeps at the input's Lance version now, no `refresh=` names the op, and the columns are covered.
pub(crate) async fn unchanged(
    catalog: &Catalog,
    graph: &GraphSpec,
    (t, names): (TableId, &[Name]),
    run: &fg_model::rpc::RunOptions,
) -> Result<bool> {
    let (mut columns, mut rows_ops) = (vec![], 0);
    for name in names {
        let (rows, op, constants, over, params) = match (name, graph.nodes.get(name)) {
            (
                Name::Rows(rows),
                Some(Node::Rows { op, constants, over: Some(over), by: None, params, .. }),
            ) => (rows, op, constants, over, params),
            (Name::Writer { source, .. }, _) if names.contains(&Name::Rows(source.clone())) => continue,
            (Name::Column { column, .. }, Some(Node::Column { op, constants, params, .. })) => {
                let binding = fg_logic::ir::binding(params.values());
                columns
                    .push((column.clone(), fg_logic::keys::recipe_key(&op.op_key, &constants.0, &binding)));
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
        let binding = fg_logic::ir::binding(params.values());
        let recipe = |k: &Key| fg_logic::keys::recipe_key(k, &constants.0, &binding);
        let accepted: Vec<Key> = std::iter::once(&op.op_key).chain(&kept).map(recipe).collect();
        let (coverage, at) = (catalog.coverage(input).await?, format!("v{lance}"));
        let done = |f: &FileId| {
            let mine = |c: &&Coverage| c.fragment == *f && &c.column_name == rows && c.files_read == at;
            coverage.iter().filter(mine).any(|c| accepted.contains(&c.recipe))
        };
        let files = catalog.files(input, head).await?;
        if !files.iter().filter(|f| f.column_name.is_none()).all(|f| done(&f.id)) {
            return Ok(false);
        }
    }
    let Some(head) = catalog.head(t).await?.filter(|_| rows_ops > 0) else { return Ok(false) };
    let files = catalog.files(t, head).await?;
    Ok(crate::facts::covered(&files, &catalog.coverage(t).await?, &columns, &catalog.recipes(t).await?))
}

/// Whether column `r` (of a table at `head`) was computed by `limit=` runs only: its recipe's job
/// ran with a limit, and some live fragment lacks the column's coverage.
pub(crate) async fn sampled(
    catalog: &Catalog,
    r: &fg_model::record::Recipe,
    head: Option<u64>,
) -> Result<bool> {
    let (Some(job), Some(head)) = (r.job, head) else { return Ok(false) };
    let options = catalog.job(job).await?.map(|j| j.options).unwrap_or_default();
    let limited =
        serde_json::from_str::<fg_model::rpc::RunOptions>(&options).is_ok_and(|o| o.limit.is_some());
    if !limited {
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
    for name in graph.nodes.keys() {
        let (Name::Rows(rows), Some(Node::Rows { over: Some(over), .. })) = (name, graph.nodes.get(name))
        else {
            continue;
        };
        let Some(t) = catalog.table_id(over).await? else { continue };
        let coverage = catalog.coverage(t).await?;
        let last = coverage.iter().filter(|c| &c.column_name == rows).max_by_key(|c| c.fragment);
        out.extend(last.map(|c| (name.clone(), c.op_key)));
    }
    Ok(out)
}

/// Whether `refresh=` (whole or sliced) names an op among `names`: its lease runs although covered.
pub(crate) fn refreshes(graph: &GraphSpec, names: &[Name], run: &fg_model::rpc::RunOptions) -> bool {
    let op = |n: &Name| match graph.nodes.get(n) {
        Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => {
            Some(op.name.as_str())
        }
        _ => None,
    };
    let named = |o: &str| run.refresh.iter().any(|r| r == o) || run.slices.iter().any(|s| s.op == o);
    names.iter().filter_map(op).any(named)
}

/// `submit` with each target column it names but does not define (a column reopened from another
/// process) filled with its current recipe's node from the defining job's IR, and that job's bundle.
/// A run whose ops come from two bundles (its own code and a stored recipe's) is refused naming the
/// column: one job runs one bundle.
pub(crate) async fn stored_recipes(
    catalog: &Catalog,
    submit: &fg_model::rpc::Submit,
) -> Result<Option<fg_model::rpc::Submit>> {
    use fg_logic::ir::Target;
    let mut graph = GraphSpec::decode(&submit.ir)?;
    let mut missing = vec![];
    for target in &graph.targets {
        if let Target::Column { table, column } = target {
            let name = Name::Column { table: table.clone(), column: column.clone() };
            if !graph.nodes.contains_key(&name) {
                missing.push((name, table.clone(), column.clone()));
            }
        }
    }
    if missing.is_empty() {
        return Ok(None);
    }
    let own = graph.nodes.values().any(|n| !matches!(n, Node::Writer { .. } | Node::View { .. }));
    let mut bundle = own.then(|| submit.meta.bundle.clone());
    for (name, table, column) in missing {
        let undefined = || fg_model::Error::Invalid(format!("column {table}.{column} has no recipe to run"));
        let t = catalog.table_id(&table).await?.ok_or_else(undefined)?;
        let recipes = catalog.recipes(t).await?;
        let job = recipes
            .into_iter()
            .find(|r| r.column_name == column)
            .and_then(|r| r.job)
            .ok_or_else(undefined)?;
        let job = catalog.job(job).await?.ok_or_else(undefined)?;
        let node = GraphSpec::decode(job.ir.as_deref().unwrap_or_default().as_bytes())?.nodes.remove(&name);
        graph.nodes.insert(name, node.ok_or_else(undefined)?);
        if bundle.get_or_insert_with(|| job.bundle.clone()) != &job.bundle {
            let id = job.id;
            let why = format!(
                "column {table}.{column} runs the code of {id}; define its op here to run it with this code"
            );
            return Err(fg_model::Error::Invalid(why));
        }
    }
    let mut filled = submit.clone();
    (filled.ir, filled.meta.bundle) = (graph.encode(), bundle.flatten());
    Ok(Some(filled))
}
