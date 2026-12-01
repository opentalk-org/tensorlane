//! How a run's options and earlier runs shape its leases: `keep=`, `LeaseOptions`, and what 1→N ops
//! expanded (`coverage(input, fragment, <Rows name>)`), so an unchanged rerun makes no lease.

use crate::jobs::{ControlError, Target};
use arrow_array::cast::AsArray;
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec};
use fg_logic::keys;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::lease::LeaseOptions;
use fg_model::part::Expanded;
use fg_model::record::{Coverage, File, Recipe, TableKind};
use fg_model::rpc::{RunOptions, SliceRows, Submit};
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::cast;
use std::sync::Weak;

/// A lease's options for `names` on `t`: `follow`, `limit`, slices, refreshed keys, `index=`, `disk_cache=`.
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
    let mut live = vec![]; // listed editable tables (execution.md): the node watches those it reads
    for target in &graph.targets {
        let fg_logic::ir::Target::Table(name) = target else { continue };
        let made = graph.nodes.keys().any(|n| n.table() == Some(name.as_str()));
        live.extend(if made { None } else { catalog.table_id(name).await? });
    }
    Ok(LeaseOptions { follow, limit, slice, only, index, refresh, disk_cache, live, ..Default::default() })
}

/// Records `keep=`: each kept op's new key keeps the last key that wrote its output, and that one's.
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

/// The rows each `Slice` of an op the lease runs selects (`LeaseOptions.slice`): its SQL's first column.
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
pub(crate) fn read_at(plan: &crate::facts::Plan, names: &[Name]) -> Option<Vec<(String, Key)>> {
    let read = |((c, r), n): ((String, Key), &Name)| {
        let streams =
            keys::streams_at(plan.graph.nodes[n].params().values(), |t| plan.heads.get(t).copied())?;
        Some((c, keys::recipe_at(r, &streams)))
    };
    crate::facts::columns_of(&plan.graph, names)?.into_iter().zip(names).map(read).collect()
}

/// The coverage of what 1→N leases expanded whole, with their jobs, at the last version read live.
pub(crate) async fn expanded(catalog: &Catalog, done: &[(JobId, &Expanded)]) -> Result<Vec<Coverage>> {
    let mut out = vec![];
    for (job, e) in done {
        let later = catalog.versions(e.table).await?.into_iter().filter(|v| v.lance > e.version);
        let lance = later.take_while(|v| v.job == Some(*job)).last().map_or(e.version, |v| v.lance);
        if lance == 0 {
            continue; // nothing of its input committed yet
        }
        let row = |&fragment| Coverage {
            table_id: e.table,
            fragment,
            column_name: e.name.clone(),
            op_key: e.op_key,
            files_read: format!("v{lance}"),
            sample: None,
            recipe: e.recipe,
        };
        out.extend(e.fragments.iter().map(row));
    }
    Ok(out)
}

/// Whether a lease of 1→N or stream ops has nothing to do: no `refresh=`, its columns covered, each
/// 1→N input expanded at its Lance version now, each stream `resume::returned`.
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
        let Some(mut streams) = streams else { return Ok(false) };
        streams.extend(keys::read_recipes(params.values(), input, &catalog.recipes(input).await?));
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

/// Whether column `r` at `head` comes from `limit=` runs only: some live fragment lacks its coverage.
pub(crate) async fn sampled(catalog: &Catalog, r: &Recipe, head: Option<u64>) -> Result<bool> {
    let (Some(job), Some(head)) = (r.job, head) else { return Ok(false) };
    if crate::resume::limit(catalog, job).await?.is_none() {
        return Ok(false);
    }
    let files = catalog.files(r.table_id, head).await?;
    let (coverage, recipes) = (catalog.coverage(r.table_id).await?, catalog.recipes(r.table_id).await?);
    Ok(!crate::facts::covered(&files, &coverage, &[(r.column_name.clone(), r.recipe)], &recipes))
}

/// The op key that last expanded each 1→N op's input (`Rows` name → key): what `keep=` keeps.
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
        Some(Node::Actor { op, .. }) => Some(op), // its checkpoints are a chain, found by op key
        _ => None,
    }
}

/// Whether `refresh=` (whole or sliced) names an op among `names`: its lease runs although covered.
pub(crate) fn refreshes(graph: &GraphSpec, names: &[Name], run: &RunOptions) -> bool {
    let op = |n: &Name| op_of(graph, n).map(|o| o.name.as_str());
    let named = |o: &str| run.refresh.iter().any(|r| r == o) || run.slices.iter().any(|s| s.op == o);
    names.iter().filter_map(op).any(named)
}

/// `submit` with each target column it names and each current recipe of a table it lists, that it
/// does not define, filled from the recipe's defining job, and with `indexes::writers`. One run ships
/// one bundle: a named column of another is refused; a listed table's is read as stored.
pub(crate) async fn stored_recipes(catalog: &Catalog, submit: &Submit) -> Result<Option<Submit>> {
    use fg_logic::ir::{Param, Target};
    let mut graph = GraphSpec::decode(&submit.ir)?;
    let mut missing = vec![]; // (table, column, named)
    for target in &graph.targets {
        match target {
            Target::Column { table, column } => missing.push((table.clone(), column.clone(), true)),
            Target::Table(table) => {
                let Some(t) = catalog.table_id(table).await? else { continue };
                let recipes = catalog.recipes(t).await?.into_iter();
                missing.extend(recipes.map(|r| (table.clone(), r.column_name, false)));
            }
            _ => {}
        }
    }
    missing.retain(|(table, column, _)| {
        !graph.nodes.contains_key(&Name::Column { table: table.clone(), column: column.clone() })
    });
    let own = graph.nodes.values().any(|n| !matches!(n, Node::Writer { .. } | Node::View { .. }));
    let mut filled = submit.clone();
    if !crate::indexes::writers(catalog, &mut graph, &mut filled.meta).await? && missing.is_empty() {
        return Ok(None);
    }
    let mut bundle = own.then(|| submit.meta.bundle.clone());
    for (table, column, named) in missing {
        let recipes = match catalog.table_id(&table).await? {
            Some(t) => catalog.recipes(t).await?,
            None => vec![],
        };
        let job = recipes.into_iter().find(|r| r.column_name == column).and_then(|r| r.job);
        let job = if let Some(j) = job { catalog.job(j).await? } else { None };
        let ir = job.as_ref().and_then(|j| j.ir.as_deref()).unwrap_or_default();
        let saved = (!ir.is_empty()).then(|| GraphSpec::decode(ir.as_bytes())).transpose()?;
        let mut saved = saved.map(|g| g.nodes).unwrap_or_default();
        let name = Name::Column { table: table.clone(), column: column.clone() };
        let (Some(job), Some(node)) = (job, saved.remove(&name)) else {
            if named {
                return Err(Error::Invalid(format!("column {table}.{column} has no recipe to run")));
            }
            continue; // a listed table's column this run cannot reopen is read as stored
        };
        if bundle.get_or_insert_with(|| job.bundle.clone()) != &job.bundle {
            if !named {
                continue;
            }
            let id = job.id;
            return Err(Error::Invalid(format!(
                "column {table}.{column} runs the code of {id}; define its op here to run it with this code"
            )));
        }
        let mut todo = vec![(node, name)];
        while let Some((node, name)) = todo.pop() {
            for leaf in node.leaves() {
                let Param::Column { column: c, .. } = leaf else { continue };
                let n = Name::Column { table: table.clone(), column: c.clone() };
                todo.extend(c.starts_with('_').then(|| saved.remove(&n)).flatten().map(|p| (p, n)));
            }
            graph.nodes.entry(name).or_insert(node);
        }
    }
    (filled.ir, filled.meta.bundle) = (graph.encode(), bundle.flatten());
    Ok(Some(filled))
}

impl crate::Shared {
    /// The editable tables the job lists, with their heads at `plan`: their edits reach its outputs.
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

    /// The output table of `names`: a view's, writers' or input-less value's is created on first use.
    pub(crate) async fn output(&self, table: &str, names: &[Name], graph: &GraphSpec) -> Result<TableId> {
        let own =
            |n: &Name| matches!(graph.nodes.get(n), Some(v @ Node::Value { .. }) if v.streams().is_empty());
        match names.iter().find(|n| !matches!(n, Name::Column { .. } | Name::Value(_)) || own(n)) {
            Some(Name::View(_)) => self.blocks.table(table, TableKind::View).await,
            Some(_) => self.blocks.defined(table, TableKind::Op).await,
            None => self.table(table).await,
        }
    }

    /// Claims the columns `job` defines; a running job defining one with other code refuses it, and
    /// one with the same code computes the same cells: `job` waits for it (`after`), unless it follows.
    pub(crate) fn claim(&self, j: JobId, ts: &[Target], reuse: bool) -> Result<Option<JobId>, ControlError> {
        let following = self.following(); // before `claims`: `yields` locks the fleet first
        let mut claims = self.claims.lock().unwrap();
        let (all, mut wait) = (|| ts.iter().flat_map(|t| std::iter::once(t).chain(&t.also)), None);
        for t in all() {
            for (column, key, ..) in &t.recipes {
                match claims.get(&(t.t, column.clone())) {
                    Some((other, k)) if k != key => {
                        let column = format!("{}.{column}", t.table);
                        return Err(ControlError::RecipeConflict { column, job: *other });
                    }
                    Some((o, _)) if reuse && *o != j && !following.contains(o) => wait = Some(*o),
                    _ => {}
                }
            }
        }
        for t in all().filter(|_| wait.is_none()) {
            for (column, key, ..) in &t.recipes {
                claims.insert((t.t, column.clone()), (j, *key));
            }
        }
        Ok(wait)
    }

    fn following(&self) -> std::collections::BTreeSet<JobId> {
        let fleet = self.fleet.lock().unwrap();
        let leases = fleet.leases.values().map(|h| &h.lease).chain(fleet.waiting.iter().flatten());
        leases.filter(|l| l.options.follow).map(|l| l.job).collect()
    }
}

/// Plans `job` again once `other` (`Shared::claim`) ends or follows; boxed: `submit` spawns it.
pub(crate) fn after(w: Weak<crate::Shared>, other: JobId, job: JobId, run: Submit) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let held = |s: &crate::Shared| s.claims.lock().unwrap().values().any(|c| c.0 == other);
        while let Some(s) = w.upgrade().filter(|s| held(s) && !s.following().contains(&other)) {
            if let Ok(None) = tokio::time::timeout(s.config.commit_interval, s.jobs.wait(other)).await {
                tokio::time::sleep(s.config.commit_interval).await; // `other` plans: nothing to wait on yet
            }
        }
        let Some(s) = w.upgrade() else { return }; // the coordinator closed
        if let Err(e) = s.submit(Some(job), &run).await {
            s.settle_job(job, fg_model::record::JobState::Failed, Some(e.to_string()), Ok(()));
        }
    })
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
        if run.follow {
            return Ok(false); // it follows its inputs until cancelled, however current they are now
        }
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
