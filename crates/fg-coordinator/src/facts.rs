//! Fact phases of planning (core-model §5, F1/F2), from catalog and head cache (never row data).

use crate::catalog::Catalog;
use crate::gc::keep;
use crate::jobs::ControlError;
use crate::scan;
use crate::sql_srv::{self as sql, Params, classify};
use crate::tables as system;
pub use crate::values::HeadCache;
use fg_logic::ir::{GraphSpec, Name, Node, Selection};
use fg_logic::refuse::{self, Facts, Recorded};
use fg_model::fleet::Op;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::record::{Coverage, File, Job, JobState, Recipe};
use fg_model::rpc::{RunOptions, Submit, WorkerDef};
use fg_model::wire::{Env, Lease, LeaseState, LiveInput, RunRef, Work};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::try_join_all;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use tokio::sync::OnceCell;

/// A planned job: what runs, what is read, and the fixed input versions.
#[derive(Debug)]
pub struct Plan {
    pub graph: GraphSpec,
    pub selection: Selection,
    pub heads: BTreeMap<String, (TableId, Option<u64>)>,
    pub views: BTreeMap<String, BTreeSet<String>>,
    pub overlay_keeps: BTreeMap<Key, Vec<Key>>,
}

pub async fn plan(
    store: &Store,
    catalog: &Catalog,
    cache: &HeadCache,
    ir: &[u8],
    opts: Option<&RunOptions>,
) -> Result<Plan, ControlError> {
    let mut graph = GraphSpec::decode(ir)?;
    let (ctx, mut facts, mut names) = (OnceCell::new(), Facts::default(), BTreeSet::new());
    for (name, node) in &mut graph.nodes {
        names.extend(name.table().map(String::from));
        match (name, node) {
            (Name::Writer { source, .. }, _) => _ = names.insert(source.clone()),
            (_, n @ (Node::Value { .. } | Node::Rows { .. } | Node::Actor { .. } | Node::Column { .. })) => {
                let over = match n {
                    Node::Rows { over, .. } => over.clone(),
                    _ => None,
                };
                names.extend(n.streams().into_iter().map(String::from).chain(over));
            }
            (Name::View(v), Node::View { sql, params }) => {
                *sql = sql::canonical(sql, &Params::from_json(params)?)?;
                let reads = classify::view_reads(sql, &Params::None)?;
                names.extend(reads.iter().cloned());
                facts.view_reads.insert(v.clone(), reads);
            }
            _ => {}
        }
    }
    let mut heads = BTreeMap::new();
    for name in names {
        let (table, pin) = name.split_once('@').map_or((&name[..], None), |(t, v)| (t, Some(v)));
        let sys = [system::ERRORS, system::CALLS, system::LOGS].contains(&table);
        let t = match catalog.table_id(table).await? {
            Some(t) => t,
            None if sys => system::system_table(catalog, table).await?,
            None => continue,
        };
        let head = match pin {
            Some(v) => Some(sql::version(catalog, t, table, v).await?),
            None => catalog.head(t).await?,
        };
        heads.insert(name.clone(), (t, head));
        let full = opts.is_some_and(|o| o.limit.is_none());
        if full && pin.is_none() && sampled_table(catalog, t, head).await? {
            facts.sampled_tables.insert(name.clone());
        }
        for r in catalog.recipes(t).await? {
            facts
                .outputs
                .insert(Name::Column { table: name.clone(), column: r.column_name.clone() }, r.op_key);
            let sampled = full && crate::options::sampled(catalog, &r, head).await?;
            let rec = if sampled { Recorded::Sampled(r.op_key) } else { Recorded::Computed(r.op_key) };
            facts.columns.insert((name.clone(), r.column_name), rec);
        }
    }
    if opts.is_some() && store.local_packs().is_none() {
        for (name, &(t, head)) in &heads {
            let Some(v) = head.filter(|&v| !cache.has(t, Some(v))) else { continue };
            let (files, cov, recs) =
                futures::try_join!(catalog.files(t, v), catalog.coverage(t), catalog.recipes(t))?;
            let cols: Vec<_> = graph
                .nodes
                .keys()
                .filter_map(|n| match n {
                    Name::Column { table, column } if table == name => Some(column.as_str()),
                    _ => None,
                })
                .collect();
            if cols.is_empty() {
                continue;
            }
            let hit = |f: FileId, c: &str| {
                recs.iter().filter(|r| r.column_name == c).any(|r| {
                    cov.iter().any(|k| k.fragment == f && k.column_name == c && k.recipe == r.recipe)
                })
            };
            let todo: Vec<File> = files.into_iter().filter(|f| cols.iter().any(|c| !hit(f.id, c))).collect();
            scan::prefetch(store, &todo);
        }
    }
    let schemas = heads.iter().map(|(n, &(t, h))| cache.schema_of(store, catalog, &ctx, t, n, h));
    for ((name, _), schema) in heads.iter().zip(try_join_all(schemas).await?) {
        let types = schema.fields().iter().map(|f| (f.name().clone(), f.data_type().to_string()));
        facts.schemas.insert(name.clone(), types.collect());
        for f in schema.fields() {
            facts.columns.entry((name.clone(), f.name().clone())).or_insert(Recorded::Input);
        }
    }
    let Some(opts) = opts else {
        let selection = Selection { run: graph.nodes.keys().cloned().collect(), ..Selection::default() };
        refuse::check(&graph, &selection, &facts)?;
        fg_logic::shape::writers(&graph, &facts)?;
        return Ok(Plan { graph, selection, heads, views: facts.view_reads, overlay_keeps: BTreeMap::new() });
    };
    for (name, node) in &mut graph.nodes {
        if let (Name::Writer { table, source }, Node::Writer { rank, .. }) = (name, node) {
            let t = match heads.get(table) {
                Some(&(t, _)) => t,
                None => catalog.table(table, fg_model::record::TableKind::Op).await?,
            };
            *rank = Some(catalog.rank(t, source).await?);
        }
    }
    facts.view_cols =
        classify::check_views(store, catalog, &graph, &|t| heads.get(t).and_then(|h| h.1.map(|_| h.0)))
            .await?;
    let mut selection =
        graph.select_stored(|t| heads.get(t).is_some_and(|h| h.1.is_some()), &facts.view_reads);
    fg_logic::loops::include(&mut selection, &fg_logic::loops::components(&graph, &facts.view_reads));
    facts.outputs.extend(crate::preflight::outputs_by(catalog, &graph).await?);
    refuse::check(&graph, &selection, &facts)?;
    fg_logic::shape::check(&graph, &selection, opts, &facts)?;
    let overlay_keeps =
        crate::options::keep(store, catalog, &mut graph, &selection, opts, &facts.outputs).await?;
    Ok(Plan { graph, selection, heads, views: facts.view_reads, overlay_keeps })
}

async fn sampled_table(catalog: &Catalog, t: TableId, head: Option<u64>) -> Result<bool> {
    let Some(v) = head else { return Ok(false) };
    if catalog.table_row(t).await?.kind == fg_model::record::TableKind::Editable {
        return Ok(false);
    }
    let rows = catalog.versions_after(t, v.saturating_sub(1)).await?;
    let Some(cur) = rows.iter().find(|r| r.version == v) else { return Ok(false) };
    if let Some(job) = cur.job {
        return Ok(crate::resume::limit(catalog, job).await?.is_some());
    }
    if cur.lance == 0 || cur.lance == cur.version {
        return Ok(false);
    }
    let Some(job) = catalog.version_job_for_lance(t, cur.lance).await? else { return Ok(false) };
    Ok(crate::resume::limit(catalog, job).await?.is_some())
}

/// The columns and recipe keys a lease writes, if it writes only computed columns.
pub fn columns_of(graph: &GraphSpec, names: &[Name]) -> Option<Vec<(String, Key)>> {
    names
        .iter()
        .map(|n| match (n, graph.nodes.get(n)?) {
            (Name::Column { column, .. }, Node::Column { op, constants, params, .. }) => {
                let binding = fg_logic::keys::binding(params.values());
                Some((column.clone(), fg_logic::keys::recipe_key(&op.op_key, &constants.0, &binding)))
            }
            _ => None,
        })
        .collect()
}

/// The Lance version under each head (O-D1): cell-only rounds do not advance Lance.
pub async fn lance(
    catalog: &Catalog,
    heads: &[(String, TableId, Option<u64>)],
) -> Result<Vec<(TableId, u64)>> {
    let futs = heads.iter().filter_map(|&(_, t, v)| {
        let v = v?;
        Some(async move {
            let lance = match catalog.head_row(t).await? {
                Some(h) if h.version == v => Some(h.lance),
                _ => {
                    let rows = catalog.versions_after(t, v.saturating_sub(1)).await?;
                    rows.into_iter().find(|r| r.version == v).map(|r| r.lance)
                }
            };
            Ok::<_, Error>(lance.map(|l| (t, l)))
        })
    });
    Ok(try_join_all(futs).await?.into_iter().flatten().collect())
}

/// The op keys of the columns, rows and values a lease computes.
pub fn op_keys(graph: &GraphSpec, names: &[Name]) -> Vec<Key> {
    names.iter().filter_map(|n| crate::options::op_of(graph, n)).map(|o| o.op_key).collect()
}

/// Whether every live fragment has coverage of each `(column, recipe key)`.
pub fn covered(files: &[File], coverage: &[Coverage], columns: &[(String, Key)], recipes: &[Recipe]) -> bool {
    lacking(files, coverage, columns, recipes).is_empty()
}

/// The live fragments of `fs` lacking `covered`'s coverage of one of `columns`.
pub fn lacking(fs: &[File], cov: &[Coverage], columns: &[(String, Key)], rs: &[Recipe]) -> Vec<FileId> {
    let by: HashMap<_, _> = cov.iter().map(|c| ((c.fragment, c.column_name.as_str()), c)).collect();
    let covers = |f: FileId, (col, key): &(String, Key)| {
        by.get(&(f, col.as_str()))
            .is_some_and(|c| c.recipe == *key && c.files_read == keep::reads(col, f, rs, fs))
    };
    fs.iter()
        .filter(|f| f.column_name.is_none() && !columns.iter().all(|c| covers(f.id, c)))
        .map(|f| f.id)
        .collect()
}

/// Input files, recipes, coverage, cache runs, and `_id` runs a lease on `table` reads at V.
pub async fn lease_state(
    catalog: &Catalog,
    table: TableId,
    heads: &[(String, TableId, Option<u64>)],
    columns: &[(String, Key)],
    op_keys: &[Key],
) -> Result<LeaseState> {
    let (mut state, mut unborn, mut seen_tables, mut seen_files) =
        (LeaseState::default(), vec![], BTreeSet::new(), BTreeSet::new());
    for (name, t, v) in heads {
        let first = seen_tables.insert(*t);
        let Some(v) = v else {
            if first {
                unborn.extend(catalog.recipes(*t).await?);
            }
            continue;
        };
        let (files, recipes, coverage) =
            futures::try_join!(catalog.files(*t, *v), catalog.recipes(*t), catalog.coverage(*t))?;
        if *t == table && !name.contains('@') {
            state.id_runs = files.iter().filter(|f| f.column_name.is_none()).map(RunRef::of).collect();
            if first {
                let writes: BTreeSet<&str> = columns.iter().map(|c| c.0.as_str()).collect();
                state.coverage.extend(coverage.into_iter().filter(|c| {
                    writes.contains(c.column_name.as_str()) || c.column_name.starts_with("__fg_0:")
                }));
            }
        } else if first {
            state.coverage.extend(coverage);
        }
        state.files.extend(files.into_iter().filter(|f| seen_files.insert(f.id)));
        if first {
            let declared = keep::declared(catalog, &recipes).await?;
            state.declared.extend(declared.into_iter().map(|(c, f)| (*t, c, f)));
            state.recipes.extend(recipes);
        }
    }
    state.recipes.extend(unborn);
    let mut keys: BTreeSet<Key> =
        op_keys.iter().copied().chain(state.recipes.iter().map(|r| r.op_key)).collect();
    let keep_keys: BTreeSet<Key> =
        keys.iter().copied().chain(state.recipes.iter().map(|r| r.op_key)).collect();
    let kepts = try_join_all(
        keep_keys.into_iter().map(|k| async move { Ok::<_, Error>((k, catalog.keeps(k).await?)) }),
    )
    .await?;
    let km = catalog.ve().keep_map().await?;
    for (key, mut kept) in kepts {
        let canon = km.canon_fn(key);
        let _ = (canon != key && !kept.contains(&canon)).then(|| kept.push(canon));
        let _ = op_keys.contains(&key).then(|| keys.extend(&kept));
        state.keeps.extend(Some((key, kept)).filter(|k| !k.1.is_empty()));
    }
    let caches = try_join_all(keys.into_iter().map(|k| async move {
        Ok::<_, Error>((k, catalog.column_cell_runs(k).await?.iter().map(RunRef::of).collect()))
    }))
    .await?;
    state.cache.extend(caches);
    Ok(state)
}

/// The `fg.ops` rows of the ops `submit` runs, defined now by `job`.
pub fn ops(submit: &Submit, job: JobId) -> Vec<Op> {
    let row = |o: &Op| Op { defined_in_job: Some(job), defined: crate::jobs::now(), ..o.clone() };
    submit.meta.ops.iter().map(row).collect()
}

/// The `fg.jobs` record of a running job: code, inputs, targets, options, and workers.
pub fn describe(id: JobId, submit: &Submit, plan: &Plan, names: &[&Name]) -> Job {
    let (json, meta) = (|v: serde_json::Value| v.to_string(), &submit.meta);
    let named = names.iter().map(|n| match n {
        Name::Column { table, column } => format!("{table}.{column}"),
        n => n.table().unwrap_or_default().to_owned(),
    });
    let wanted = if meta.targets.is_empty() { named.collect() } else { meta.targets.clone() };
    let inputs = plan.heads.iter().map(|(n, (_, v))| serde_json::json!({"table": n, "version": v}));
    let mut job = record(id, JobState::Running, crate::jobs::now());
    job.name = submit.options.name.clone();
    job.description = submit.options.description.clone();
    (job.git_commit, job.git_dirty_hash) = (meta.git_commit.clone(), meta.git_dirty_hash.clone());
    (job.bundle, job.client_host) = (meta.bundle.clone(), meta.client_host.clone());
    (job.ir, job.targets, job.inputs) =
        (String::from_utf8(submit.ir.clone()).ok(), json(wanted.into()), json(inputs.collect()));
    job.options = json(serde_json::to_value(&submit.options).unwrap_or_default());
    job.workers = json(serde_json::to_value(&submit.workers).unwrap_or_default());
    (job.tlane, job.trun, job.tvar) = (meta.tlane.clone(), meta.trun.clone(), meta.tvar.clone());
    job
}

/// Tables `names` stream, view, copy or expand that another lease of this job writes (O-D5).
pub fn live_inputs(
    plan: &Plan,
    names: &[Name],
    outputs: &BTreeMap<String, TableId>,
    own: TableId,
) -> Vec<LiveInput> {
    let streams = names.iter().filter_map(|n| plan.graph.nodes.get(n)).flat_map(|n| {
        let over = if let Node::Rows { over, .. } = n { over.as_deref() } else { None };
        n.streams().into_iter().chain(over)
    });
    let views = names.iter().filter_map(|n| if let Name::View(v) = n { plan.views.get(v) } else { None });
    let copied = names.iter().filter_map(|n| match n {
        Name::Writer { source, .. } => Some(source.as_str()),
        _ => None,
    });
    let streamed: BTreeSet<&str> = streams.chain(views.flatten().map(String::as_str)).chain(copied).collect();
    let mine: BTreeSet<&str> = names.iter().filter_map(Name::table).collect();
    streamed
        .into_iter()
        .filter(|t| !mine.contains(t))
        .filter_map(|t| outputs.get(t))
        .filter(|t| **t != own)
        .map(|&table| LiveInput { table, ordered: true, producers: vec![] })
        .collect()
}

/// Folds each loop component's targets into its first member's (core-model §5).
pub(crate) fn fold_loops(plan: &Plan, targets: &mut Vec<crate::jobs::Target>) {
    for members in fg_logic::loops::components(&plan.graph, &plan.views) {
        let tables: BTreeSet<&str> = members.iter().filter_map(Name::table).collect();
        let at: Vec<_> = (0..targets.len()).filter(|&i| tables.contains(targets[i].table.as_str())).collect();
        let col = |i: &&usize| targets[**i].names.iter().any(|n| matches!(n, Name::Column { .. }));
        at.iter().find(col).into_iter().for_each(|&i| targets.swap(at[0], i));
        for &i in at.iter().skip(1).rev() {
            let mut t = targets.remove(i);
            targets[at[0]].names.append(&mut t.names);
            targets[at[0]].also.push(t);
        }
    }
}

/// The tables `lease` writes: its table plus any other loop-component members.
pub fn writes(lease: &Lease) -> Vec<TableId> {
    let Work::Graph(ir) = &lease.work else { return vec![lease.table] };
    let Ok(ir) = fg_logic::ir::LeaseIr::decode(ir) else { return vec![lease.table] };
    let tables: Vec<_> = ir.run.iter().filter_map(|n| fg_logic::loops::output_table(&ir.graph, n)).collect();
    let out = lease.heads.iter().filter(|h| tables.contains(&h.0.as_str())).map(|h| h.1).chain([lease.table]);
    out.collect::<BTreeSet<_>>().into_iter().collect()
}

/// A lease's environment: the job's bundle, lock, and workers listing one of its ops.
pub fn env(graph: &GraphSpec, names: &[Name], submit: &Submit) -> Env {
    let ops: Vec<_> =
        names.iter().filter_map(|n| Some(crate::op_spec(graph.nodes.get(n)?)?.name.as_str())).collect();
    let runs = |w: &&WorkerDef| w.ops.iter().any(|l| ops.contains(&l.op.as_str()));
    let workers = submit.workers.iter().filter(runs).cloned().collect();
    let own = names.iter().filter_map(Name::table).find_map(|t| submit.meta.bundles.get(t));
    Env {
        bundle: own.or(submit.meta.bundle.as_ref()).cloned(),
        lock: submit.meta.lock,
        workers,
        ..Env::default()
    }
}

/// The `fg.jobs` record of a job.
pub fn record(id: JobId, status: JobState, submitted: fg_model::record::Time) -> Job {
    let fin = crate::jobs::terminal(status).then(crate::jobs::now);
    let st = (status != JobState::Queued).then_some(submitted);
    let mut j = Job { id, status, submitted, started: st, finished: fin, project_id: 1, ..Job::default() };
    (j.targets, j.inputs, j.options, j.workers) = ("[]".into(), "[]".into(), "{}".into(), "[]".into());
    j
}

/// Catalog edits for `record` and its not-yet-recorded ops (`fg.ops` only adds rows).
pub(crate) async fn job_edits(cx: &Catalog, record: &Job, submit: &Submit) -> Result<crate::blocks::Edits> {
    use crate::catalog_put::{CatalogEdit as E, PROJECT};
    let new =
        try_join_all(ops(submit, record.id).into_iter().map(|o| async {
            Ok::<_, Error>(cx.op(o.op_key).await?.is_none().then_some((PROJECT, E::Op(o))))
        }));
    Ok(std::iter::once((PROJECT, E::Job(record.clone()))).chain(new.await?.into_iter().flatten()).collect())
}
