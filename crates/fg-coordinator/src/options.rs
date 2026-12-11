//! Run options (`keep=`, `LeaseOptions`, `stored_recipes`), unchanged detection, and claim reuse.

use crate::{
    catalog::Catalog,
    jobs::{ControlError, Target},
    sql_srv as sql,
};
use arrow_array::cast::AsArray;
use fg_logic::{
    ir::{GraphSpec, Name, Node, OpSpec, Param, Target as IrTarget},
    keys,
};
use fg_model::{Error, Result, ids::*, lease::LeaseOptions, record::*, rpc::*};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::cast;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) async fn lease_options(
    (store, catalog, t, run): (&Store, &Catalog, TableId, &RunOptions),
    graph: &GraphSpec,
    names: &[Name],
) -> Result<LeaseOptions> {
    let slice = slices(store, catalog, &run.slices, graph, names).await?;
    let refresh = names
        .iter()
        .filter_map(|n| op_of(graph, n).filter(|o| run.refresh.contains(&o.name)).map(|o| o.op_key))
        .collect();
    let table = catalog.table_row(t).await.ok();
    let disk_cache = table.as_ref().is_some_and(|x| x.disk_cache);
    let index = table.map(|x| serde_json::from_str(&x.index_cols).unwrap_or_default()).unwrap_or_default();
    let only_fn = |o: &&OpSpec| run.slices.iter().any(|s| s.op == o.name && s.rows == SliceRows::Only);
    let only = names
        .iter()
        .filter_map(|n| match graph.nodes.get(n) {
            Some(Node::Column { op, .. }) => Some(op).filter(only_fn).map(|op| op.op_key),
            _ => None,
        })
        .collect();
    let mut live = vec![];
    for target in &graph.targets {
        let fg_logic::ir::Target::Table(name) = target else { continue };
        if !graph.nodes.keys().any(|n| n.table() == Some(name.as_str())) {
            live.extend(catalog.table_id(name).await?);
        }
    }
    let (follow, limit) = (run.follow, run.limit);
    Ok(LeaseOptions { follow, limit, slice, only, index, refresh, disk_cache, live, ..Default::default() })
}

pub(crate) async fn keep(
    catalog: &Catalog,
    graph: &GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &RunOptions,
    outputs: &BTreeMap<Name, Key>,
) -> Result<()> {
    for name in &selection.run {
        let Some(op) = op_of(graph, name) else { continue };
        let old = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name));
        let (Some(&old), op_key) = (old, op.op_key) else { continue };
        catalog.record_fn_keep(op_key, old).await?;
    }
    Ok(())
}

async fn slices(
    store: &Store,
    catalog: &Catalog,
    slices: &[Slice],
    graph: &GraphSpec,
    names: &[Name],
) -> Result<Vec<(Key, Vec<String>)>> {
    let views = graph
        .nodes
        .iter()
        .filter_map(|(n, node)| match (n, node) {
            (Name::View(v), Node::View { sql, params }) => Some((v.clone(), sql.clone(), params.clone())),
            _ => None,
        })
        .collect();
    let pending = sql::Pending { views, ..Default::default() };
    let mut out = vec![];
    for name in names {
        let Some(op) = op_of(graph, name) else { continue };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            let params = sql::Params::from_json(&slice.params)?;
            let batches = sql::query_with_pending(store, catalog, &pending, &slice.sql, &params).await?;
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

pub(crate) fn read_at(plan: &crate::facts::Plan, names: &[Name]) -> Option<Vec<(String, Key)>> {
    let read = |((c, r), n): ((String, Key), &Name)| {
        let streams =
            keys::streams_at(plan.graph.nodes[n].params().values(), |t| plan.heads.get(t).copied())?;
        Some((c, keys::recipe_at(r, &streams)))
    };
    crate::facts::columns_of(&plan.graph, names)?.into_iter().zip(names).map(read).collect()
}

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
            (Name::Rows(r), Some(Node::Rows { op, constants, over: Some(over), by: None, params, .. })) => {
                (r, op, constants, over, params)
            }
            (Name::Writer { source, .. }, _) if names.contains(&Name::Rows(source.clone())) => continue,
            (Name::Writer { table: wt, source }, Some(Node::Writer { column: None, rank: Some(rank) })) => {
                let ranks: BTreeSet<i64> = graph
                    .nodes
                    .iter()
                    .filter_map(|(n, nd)| match (n, nd) {
                        (Name::Writer { table, .. }, Node::Writer { rank: Some(r), .. }) if table == wt => {
                            Some(*r)
                        }
                        _ => None,
                    })
                    .collect();
                if !crate::tables::writer_unchanged(catalog, plan, (t, source, *rank), &ranks, run).await? {
                    return Ok(false);
                }
                rows_ops += 1;
                continue;
            }
            (Name::Rows(_), Some(node @ Node::Rows { op, over: None, by: None, .. })) => {
                let own = |n| fg_logic::loops::output_table(graph, n);
                let loop_ts: Vec<&str> = names.iter().filter_map(own).collect();
                let out_of = |s: &&str| loop_ts.len() < 2 || !loop_ts.contains(s);
                let outside: Vec<_> = node.streams().into_iter().filter(out_of).collect();
                let at = catalog.table_id(own(name).unwrap_or_default()).await?.unwrap_or(t);
                let mut done = false;
                for k in std::iter::once(op.op_key).chain(catalog.keeps(op.op_key).await?) {
                    done = done || crate::resume::returned(catalog, (at, k, run.limit), &outside).await?;
                }
                if !done || refreshes(graph, std::slice::from_ref(name), run) {
                    return Ok(false);
                }
                rows_ops += 1;
                continue;
            }
            (Name::View(v), Some(Node::View { sql, params })) => {
                if !crate::resume::viewed(catalog, t, (sql, params), plan.views.get(v)).await? {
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
        let up_ref = plan
            .selection
            .run
            .iter()
            .any(|n| n.table() == Some(over) && refreshes(&plan.graph, std::slice::from_ref(n), run));
        let refreshed =
            up_ref || run.refresh.contains(&op.name) || run.slices.iter().any(|s| s.op == op.name);
        let Some(input) = catalog.table_id(over).await?.filter(|_| !refreshed) else { return Ok(false) };
        let Some(head) = catalog.head(input).await? else { return Ok(false) };
        let lance = crate::facts::lance(catalog, &[(over.clone(), input, Some(head))]).await?;
        let Some(&(_, lance)) = lance.first() else { return Ok(false) };
        let (kept, binding) = (catalog.keeps(op.op_key).await?, keys::binding(params.values()));
        let Some(mut streams) = keys::streams_at(params.values(), |t| plan.heads.get(t).copied()) else {
            return Ok(false);
        };
        streams.extend(keys::read_recipes(params.values(), input, &catalog.recipes(input).await?));
        let recipe = |k: &Key| keys::recipe_at(keys::recipe_key(k, &constants.0, &binding), &streams);
        let accepted: Vec<Key> = std::iter::once(&op.op_key).chain(&kept).map(recipe).collect();
        let (coverage, at, at_v) =
            (catalog.coverage(input).await?, format!("v{lance}"), format!("v{lance}:{head}"));
        let hit = |c: &&Coverage, f: FileId| {
            c.fragment == f && &c.column_name == rows && (c.files_read == at_v || c.files_read == at)
        };
        let done = |f: FileId| coverage.iter().filter(|c| hit(c, f)).any(|c| accepted.contains(&c.recipe));
        let parents: Vec<File> =
            catalog.files(input, head).await?.into_iter().filter(|f| f.column_name.is_none()).collect();
        emptied |= parents.is_empty();
        if !parents.iter().all(|f| done(f.id)) {
            return Ok(false);
        }
    }
    let Some(head) = (rows_ops > 0).then_some(catalog.head(t).await?.unwrap_or(0)) else { return Ok(false) };
    let files = catalog.files(t, head).await?;
    let stale = emptied && files.iter().any(|f| f.column_name.is_none());
    let (coverage, recipes) = (catalog.coverage(t).await?, catalog.recipes(t).await?);
    Ok(!stale && crate::facts::covered(&files, &coverage, &columns, &recipes))
}

pub(crate) async fn sampled(catalog: &Catalog, r: &Recipe, head: Option<u64>) -> Result<bool> {
    let (Some(job), Some(head)) = (r.job, head) else { return Ok(false) };
    if crate::resume::limit(catalog, job).await?.is_none() {
        return Ok(false);
    }
    let t = r.table_id;
    let (f, c, rs) = futures::try_join!(catalog.files(t, head), catalog.coverage(t), catalog.recipes(t))?;
    Ok(!crate::facts::covered(&f, &c, &[(r.column_name.clone(), r.recipe)], &rs))
}

pub(crate) async fn outputs_by(catalog: &Catalog, graph: &GraphSpec) -> Result<Vec<(Name, Key)>> {
    let mut out = vec![];
    for (name, node) in &graph.nodes {
        match (name, node) {
            (Name::Rows(rows), Node::Rows { over: Some(over), .. }) => {
                let Some(t) = catalog.table_id(over).await? else { continue };
                let cov = catalog.coverage(t).await?;
                let last = cov.iter().filter(|c| &c.column_name == rows).max_by_key(|c| c.fragment);
                out.extend(last.map(|c| (name.clone(), c.op_key)));
            }
            (Name::Rows(_), Node::Rows { over: None, op, .. }) => {
                let Some(n) = fg_logic::loops::output_table(graph, name) else { continue };
                let Some(t) = catalog.table_id(n).await? else { continue };
                let q = fg_model::record::Query {
                    filter: Some(
                        "op_key <> ? AND op_key IN (SELECT op_key FROM chains WHERE owner_edge = ? AND links > 0)"
                            .into(),
                    ),
                    binds: vec![op.op_key.to_string().into(), catalog.source_id(t).into()],
                    ..Default::default()
                };
                out.extend(
                    catalog.rows::<fg_model::fleet::Op>(q).await?.last().map(|o| (name.clone(), o.op_key)),
                );
            }
            _ => {}
        }
    }
    Ok(out)
}

pub(crate) fn op_of<'g>(graph: &'g GraphSpec, n: &Name) -> Option<&'g OpSpec> {
    graph.nodes.get(n).and_then(crate::op_spec)
}

pub(crate) fn refreshes(graph: &GraphSpec, names: &[Name], run: &RunOptions) -> bool {
    let op = |n: &Name| op_of(graph, n).map(|o| o.name.as_str());
    let named = |o: &str| run.refresh.iter().any(|r| r == o) || run.slices.iter().any(|s| s.op == o);
    names.iter().filter_map(op).any(named)
}

pub(crate) async fn stored_recipes(catalog: &Catalog, submit: &Submit) -> Result<Option<Submit>> {
    let mut graph = GraphSpec::decode(&submit.ir)?;
    let mut missing = vec![];
    for target in &graph.targets {
        match target {
            IrTarget::Column { table, column } => missing.push((table.clone(), column.clone(), true)),
            IrTarget::Table(table) => {
                let Some(t) = catalog.table_id(table).await? else { continue };
                missing.extend(
                    catalog.recipes(t).await?.into_iter().map(|r| (table.clone(), r.column_name, false)),
                );
            }
            _ => {}
        }
    }
    missing
        .retain(|(t, c, _)| !graph.nodes.contains_key(&Name::Column { table: t.clone(), column: c.clone() }));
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
        let mut saved =
            (!ir.is_empty()).then(|| GraphSpec::decode(ir.as_bytes())).transpose()?.unwrap_or_default();
        let name = Name::Column { table: table.clone(), column: column.clone() };
        let (Some(job), Some(node)) = (job, saved.nodes.remove(&name)) else {
            if named {
                return Err(Error::Invalid(format!("column {table}.{column} has no recipe to run")));
            }
            continue;
        };
        if bundle.get_or_insert_with(|| job.bundle.clone()) != &job.bundle {
            if !named {
                continue;
            }
            return Err(Error::Invalid(format!(
                "column {table}.{column} runs the code of {}; define its op here to run it with this code",
                job.id
            )));
        }
        let (mut todo, mut added) = (vec![(node, name)], vec![]);
        while let Some((node, name)) = todo.pop() {
            for leaf in node.leaves() {
                if let Param::Column { column: c, .. } = leaf {
                    let n = Name::Column { table: table.clone(), column: c.clone() };
                    todo.extend(c.starts_with('_').then(|| saved.nodes.remove(&n)).flatten().map(|p| (p, n)));
                }
            }
            added.push(name.clone());
            graph.nodes.entry(name).or_insert(node);
        }
        for (g, members) in saved.groups {
            for n in added.iter().filter(|n| members.contains(n)) {
                graph.groups.entry(g.clone()).or_default().insert(n.clone());
            }
        }
    }
    (filled.ir, filled.meta.bundle) = (graph.encode(), bundle.flatten());
    Ok(Some(filled))
}

impl crate::Shared {
    pub(crate) async fn editable(
        &self,
        plan: &crate::facts::Plan,
        targets: &[Target],
    ) -> Result<Vec<(TableId, u64)>> {
        let wanted = |x: &&Target| plan.graph.targets.contains(&IrTarget::Table(x.table.clone()));
        let head = |x: &Target| plan.heads.get(&x.table).and_then(|h| Some((h.0, h.1?)));
        let heads: Vec<(TableId, u64)> = targets.iter().filter(wanted).filter_map(head).collect();
        if heads.is_empty() {
            return Ok(vec![]);
        }
        let tables = self.catalog.tables().await?;
        let editable = |t: TableId| tables.iter().any(|x| x.id == t && x.kind == TableKind::Editable);
        Ok(heads.into_iter().filter(|h| editable(h.0)).collect())
    }

    pub(crate) async fn output(&self, table: &str, names: &[Name], graph: &GraphSpec) -> Result<TableId> {
        let own =
            |n: &Name| matches!(graph.nodes.get(n), Some(v @ Node::Value { .. }) if v.streams().is_empty());
        match names.iter().find(|n| !matches!(n, Name::Column { .. } | Name::Value(_)) || own(n)) {
            Some(Name::View(_)) => self.blocks.table(table, TableKind::View).await,
            Some(_) => self.blocks.defined(table, TableKind::Op).await,
            None => self.table(table).await,
        }
    }

    pub(crate) fn claim(&self, j: JobId, ts: &[Target], reuse: bool) -> Result<Option<JobId>, ControlError> {
        let following = self.following();
        let mut claims = self.claims.lock().unwrap();
        let (all, mut wait) = (|| ts.iter().flat_map(|t| std::iter::once(t).chain(&t.also)), None);
        for t in all() {
            for (column, key, ..) in &t.recipes {
                if let Some((o, k)) = claims.get(&(t.t, column.clone()))
                    && k == key
                    && reuse
                    && *o != j
                    && !following.contains(o)
                {
                    wait = Some(*o);
                }
            }
        }
        for t in all().filter(|_| wait.is_none()) {
            if t.recipes.is_empty() {
                claims.insert((t.t, format!("@{j}")), (j, Key::default()));
            }
            for (column, key, ..) in &t.recipes {
                claims.insert((t.t, column.clone()), (j, *key));
            }
        }
        Ok(wait)
    }

    pub(crate) fn following(&self) -> BTreeSet<JobId> {
        let fleet = self.fleet.lock().unwrap();
        let leases = fleet.leases.values().map(|h| &h.lease).chain(fleet.waiting.iter().flatten());
        leases.filter(|l| l.options.follow).map(|l| l.job).collect()
    }

    pub(crate) async fn settled(
        &self,
        plan: &crate::facts::Plan,
        (t, names): (TableId, &[Name]),
        heads: &[(String, TableId, Option<u64>)],
        run: &RunOptions,
    ) -> Result<bool> {
        if !run.follow && unchanged(&self.catalog, plan, (t, names), run).await? {
            return Ok(true);
        }
        let columns = read_at(plan, names);
        let head = heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
        let (Some(columns), Some(head), false) = (columns, head, run.follow) else { return Ok(false) };
        let cat = &self.catalog;
        if refreshes(&plan.graph, names, run) {
            return Ok(false);
        }
        let (f, c, r) = futures::try_join!(cat.files(t, head), cat.coverage(t), cat.recipes(t))?;
        let cur_ok = columns.iter().all(|(col, k)| {
            r.iter().rev().find(|rc| rc.column_name == *col).is_some_and(|rc| rc.recipe == *k)
        });
        let ve_done = cur_ok
            && !plan.graph.edge_hashes.is_empty()
            && names.iter().all(|n| plan.graph.deps(n).is_empty())
            && crate::placement::ve_plan_all_done(cat, &plan.graph, t, names, &columns).await?;
        Ok(ve_done || (cur_ok && crate::facts::covered(&f, &c, &columns, &r)))
    }
}

pub(crate) use crate::blobs::after;
