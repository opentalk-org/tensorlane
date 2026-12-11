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
use fg_model::{Result, ids::*, lease::LeaseOptions, record::*, rpc::*};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::cast;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) async fn lease_options(
    (store, catalog, t, run): (&Store, &Catalog, TableId, &RunOptions),
    graph: &GraphSpec,
    names: &[Name],
    overlay_keeps: &BTreeMap<Key, Vec<Key>>,
) -> Result<LeaseOptions> {
    let table = catalog.table_row(t).await.ok();
    let tbl_name = table.as_ref().map(|x| x.name.as_str()).unwrap_or("");
    let (slice, slice_predicates) = slices(store, catalog, tbl_name, &run.slices, graph, names).await?;
    let refresh = names
        .iter()
        .filter_map(|n| op_of(graph, n).filter(|o| run.refresh.contains(&o.name)).map(|o| o.op_key))
        .collect();
    let keep = names
        .iter()
        .filter_map(|n| op_of(graph, n))
        .filter_map(|o| overlay_keeps.get(&o.op_key).map(|v| (o.op_key, v.clone())))
        .collect();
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
        if let fg_logic::ir::Target::Table(name) = target
            && !graph.nodes.keys().any(|n| n.table() == Some(name.as_str()))
        {
            live.extend(catalog.table_id(name).await?);
        }
    }
    let (follow, limit) = (run.follow, run.limit);
    Ok(LeaseOptions {
        follow,
        limit,
        keep,
        slice,
        slice_predicates,
        only,
        index,
        refresh,
        disk_cache,
        live,
        ..Default::default()
    })
}

pub(crate) async fn keep(
    store: &Store,
    catalog: &Catalog,
    graph: &mut GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &RunOptions,
    outputs: &BTreeMap<Name, Key>,
) -> Result<BTreeMap<Key, Vec<Key>>> {
    let mut overlays: BTreeMap<Key, Vec<Key>> = BTreeMap::new();
    for name in &selection.run {
        let Some(op) = op_of(graph, name).cloned() else { continue };
        let old = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name));
        let (Some(&old), op_key) = (old, op.op_key) else { continue };
        let op_slices: Vec<&str> =
            opts.slices.iter().filter(|s| s.op == op.name).map(|s| s.sql.as_str()).collect();
        if op_slices.is_empty() {
            catalog.record_fn_keep(store, op_key, old).await?;
        } else {
            overlays.entry(op_key).or_default().push(old);
            if let Name::Column { table, column } = name {
                let key = format!("{table}.{column}");
                let base = graph.edge_hashes.get(&key).copied().unwrap_or(old);
                let ov = fg_logic::value_edge::overlay_edge_hash(base, &op_slices.join(" AND "), op_key);
                graph.edge_hashes.insert(key, ov);
                if let Some(vt) = graph.ve_tables.get_mut(table) {
                    vt.derived_edges.insert(column.clone(), ov);
                }
                let mut dirty = BTreeSet::from([(table.clone(), column.clone())]);
                let mut changed = true;
                while changed {
                    changed = false;
                    for (dn, node) in &graph.nodes {
                        let (Name::Column { table: dt, column: dc }, Node::Column { .. }) = (dn, node) else {
                            continue;
                        };
                        if dirty.contains(&(dt.clone(), dc.clone())) {
                            continue;
                        }
                        let reads_dirty = node.leaves().into_iter().any(|p| match p {
                            Param::Column { column: pc, .. } => dirty.contains(&(dt.clone(), pc.clone())),
                            _ => false,
                        });
                        if reads_dirty {
                            let dkey = format!("{dt}.{dc}");
                            if let Some(&deh) = graph.edge_hashes.get(&dkey) {
                                let nov = fg_logic::value_edge::overlay_edge_hash(deh, "downstream", ov);
                                graph.edge_hashes.insert(dkey, nov);
                                if let Some(vt) = graph.ve_tables.get_mut(dt) {
                                    vt.derived_edges.insert(dc.clone(), nov);
                                }
                            }
                            dirty.insert((dt.clone(), dc.clone()));
                            changed = true;
                        }
                    }
                }
            }
        }
    }
    Ok(overlays)
}

async fn slices(
    store: &Store,
    catalog: &Catalog,
    table: &str,
    slices: &[Slice],
    graph: &GraphSpec,
    names: &[Name],
) -> Result<(Vec<(Key, Vec<String>)>, Vec<(Key, String)>)> {
    let views = graph
        .nodes
        .iter()
        .filter_map(|(n, node)| match (n, node) {
            (Name::View(v), Node::View { sql, params }) => Some((v.clone(), sql.clone(), params.clone())),
            _ => None,
        })
        .collect();
    let pending = sql::Pending { views, ..Default::default() };
    let (mut out, mut preds) = (vec![], vec![]);
    for name in names {
        let Some(op) = op_of(graph, name) else { continue };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            if let Some(pred) = crate::leases::pushdown_where(table, slice) {
                preds.push((op.op_key, pred));
                continue;
            }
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
    Ok((out, preds))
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

pub(crate) fn op_of<'g>(graph: &'g GraphSpec, n: &Name) -> Option<&'g OpSpec> {
    graph.nodes.get(n).and_then(crate::op_spec)
}

pub(crate) fn refreshes(graph: &GraphSpec, names: &[Name], run: &RunOptions) -> bool {
    let op = |n: &Name| op_of(graph, n).map(|o| o.name.as_str());
    let named = |o: &str| run.refresh.iter().any(|r| r == o) || run.slices.iter().any(|s| s.op == o);
    names.iter().filter_map(op).any(named)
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
                    && (k == key && reuse && *o != j && !following.contains(o))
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
