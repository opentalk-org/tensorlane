//! Shared `.lane` check, plan, run, preview, trace, and JSON-batch helpers for `fg` CLI and `fg-py`.

use crate::lane_seed::{first_resolved_table, seed_tables};
use crate::{Client, Config, Embed, unexpected};
use arrow_array::Array;
use arrow_array::cast::AsArray;
use fg_logic::ir::{Name, Node, Target};
use fg_model::ids::{JobId, Key};
use fg_model::rpc::{JobMeta, Reply, Rpc, RunOptions, Submit};
use fg_model::{Error, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub use crate::lane_seed::{
    batches_to_json, check_overwrite_guards, json_to_batch, json_values_to_batch, load_seed_batches,
    load_tvar_files,
};
pub use fg_lane::{CheckReport, Lowered, PlanEntry, PlanReport, PlanStatus, TableSeed, TvarBindings};

/// Options controlling `.lane` execution (`fg run` and Python `.lane` runner).
#[derive(Clone, Debug, Default)]
pub struct LaneRunOpts {
    pub project: Option<String>,
    pub target: Option<String>,
    pub limit: Option<u64>,
    pub follow: bool,
    pub keep: Vec<String>,
    pub refresh: Vec<String>,
    pub tag: Option<String>,
    pub scratch: bool,
    pub replace: Vec<String>,
    pub var_files: Vec<PathBuf>,
}

/// Split `file.lane::target` into `(file.lane, Some(target))` or `(file.lane, None)`.
pub fn split_target_spec(spec: &str) -> (PathBuf, Option<String>) {
    match spec.split_once("::") {
        Some((file, tgt)) if !tgt.is_empty() => (PathBuf::from(file), Some(tgt.to_owned())),
        _ => (PathBuf::from(spec), None),
    }
}

/// Load and statically check a `.lane` project file.
pub fn check_file(path: &Path, strict: bool) -> Result<CheckReport> {
    check_file_with_vars(path, strict, &[])
}

/// Load and statically check a `.lane` project file with additional `.tvar` files.
pub fn check_file_with_vars(path: &Path, strict: bool, var_files: &[PathBuf]) -> Result<CheckReport> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    resolved.vars.merge(load_tvar_files(var_files)?);
    fg_lane::check(&resolved, strict).map_err(format_diags)
}

/// Parse, resolve, and statically check an in-memory `.lane` source string against `base_dir`.
pub fn check_str(src: &str, base_dir: &Path, strict: bool) -> Result<CheckReport> {
    let file = fg_lane::parse(src).map_err(|e| Error::Invalid(e.to_string()))?;
    let mut resolved = fg_lane::resolve_file(file).map_err(|e| Error::Invalid(e.to_string()))?;
    resolved.entry = base_dir.join("<inline>.lane");
    fg_lane::check(&resolved, strict).map_err(format_diags)
}

/// Load, check, and lower a `.lane` project file into `Lowered`.
pub fn lower_file(path: &Path, strict: bool) -> Result<(CheckReport, Lowered)> {
    lower_file_with_vars(path, strict, &[])
}

/// Load, check, and lower a `.lane` project file with additional `.tvar` files into `Lowered`.
pub fn lower_file_with_vars(
    path: &Path,
    strict: bool,
    var_files: &[PathBuf],
) -> Result<(CheckReport, Lowered)> {
    lower_file_with_project(path, strict, var_files, None)
}

/// Load, check, and lower a `.lane` project file with `.tvar` files and an optional project override.
pub fn lower_file_with_project(path: &Path, strict: bool, var_files: &[PathBuf], project: Option<&str>) -> Result<(CheckReport, Lowered)> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    let extra = load_tvar_files(var_files)?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, strict).map_err(format_diags)?;
    Ok((report.clone(), fg_lane::lower_with_project(&resolved, &report, &extra, project)))
}

/// Compute a static cache-hit / stale / new plan against the store's `fg.ops` and `fg.recipes`.
pub async fn plan_file(client: &Client, path: &Path, target: Option<&str>) -> Result<PlanReport> {
    plan_file_with_vars(client, path, target, &[]).await
}

/// Compute a static cache-hit / stale / new plan with additional `.tvar` files.
pub async fn plan_file_with_vars(
    client: &Client,
    path: &Path,
    target: Option<&str>,
    var_files: &[PathBuf],
) -> Result<PlanReport> {
    let (_, lowered) = lower_file_with_vars(path, false, var_files)?;
    plan_lowered(client, &lowered, path.parent(), target).await
}

/// Compute a static cache-hit / stale / new plan for an already-lowered `.tlane`/`.trun` graph.
pub async fn plan_lowered(
    client: &Client,
    lowered: &Lowered,
    base_dir: Option<&Path>,
    target: Option<&str>,
) -> Result<PlanReport> {
    let ops_batches = client.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await?;
    let rec_batches =
        client.sql("SELECT table_name, column, op_key FROM fg.recipes WHERE current = true").await?;

    let mut stored_ops = Vec::new();
    let collect_ops = |batches: &[arrow_array::RecordBatch], out: &mut Vec<(String, Key)>| {
        for b in batches {
            let (names, keys) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
            for i in 0..b.num_rows() {
                if !names.is_null(i)
                    && !keys.is_null(i)
                    && let Ok(k) = keys.value(i).parse::<Key>()
                {
                    out.push((names.value(i).to_owned(), k));
                }
            }
        }
    };
    if let Ok(calls) =
        client.sql("SELECT op, op_key FROM fg.calls WHERE status IN ('succeeded', 'cached') ORDER BY finished").await
    {
        collect_ops(&calls, &mut stored_ops);
    }
    collect_ops(&ops_batches, &mut stored_ops);
    let mut stored_recipes = Vec::new();
    for b in &rec_batches {
        let (tbls, cols, keys) =
            (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>(), b.column(2).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !tbls.is_null(i)
                && !cols.is_null(i)
                && !keys.is_null(i)
                && let Ok(k) = keys.value(i).parse::<Key>()
            {
                stored_recipes.push((tbls.value(i).to_owned(), cols.value(i).to_owned(), k));
            }
        }
    }
    if let Ok(tbl_batches) = client.sql("SELECT name, kind, rows FROM fg.tables").await {
        for b in &tbl_batches {
            let names = b.column(0).as_string::<i32>();
            for i in 0..b.num_rows() {
                if !names.is_null(i) {
                    stored_recipes.push((names.value(i).to_owned(), String::new(), Key::default()));
                }
            }
        }
    }
    if let Some(store_uri) = lowered.default_store.as_deref() {
        let resolved_uri = if !store_uri.contains("://") && Path::new(store_uri).is_relative() {
            base_dir.map_or_else(|| store_uri.to_owned(), |p| p.join(store_uri).display().to_string())
        } else {
            store_uri.to_owned()
        };
        stored_recipes.extend(crate::lane_status::load_stored_view_keys(&resolved_uri).await);
    }
    Ok(fg_lane::plan_diff(lowered, target, &stored_ops, &stored_recipes))
}

/// Execute a `.lane` file against `client` (or a temporary scratch store when `opts.scratch` is set).
pub async fn run_file(client: &Client, path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    if opts.scratch {
        return run_scratch(path, opts).await;
    }
    let (report, lowered) = lower_file_with_project(path, false, &opts.var_files, opts.project.as_deref())?;
    let base_dir = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    run_lowered_in(client, base_dir, Some(&report), &lowered, &opts).await
}

/// Execute a `.lane` file inside a fresh temporary scratch store and wait for completion.
pub async fn run_scratch(path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    let (report, lowered) = lower_file_with_project(path, false, &opts.var_files, opts.project.as_deref())?;
    run_lowered_scratch(Some(&report), &lowered, &opts).await
}

/// Execute an already-lowered `.tlane`/`.trun` graph inside a fresh temporary scratch store.
pub async fn run_lowered_scratch(
    report: Option<&CheckReport>,
    lowered: &Lowered,
    opts: &LaneRunOpts,
) -> Result<JobId> {
    let (_tmp, scratch) = open_scratch(lowered.project.as_deref()).await?;
    let job = run_lowered(&scratch, report, lowered, opts).await?;
    scratch.wait(&job).await?;
    Ok(job)
}

/// Run a target in scratch mode on `limit` rows (or specific `_id`s) and return rows and errors as JSON.
pub async fn preview(client: &Client, target_spec: &str, limit: usize, ids: Vec<String>) -> Result<Value> {
    let (path, target) = split_target_spec(target_spec);
    let (_, lowered) = lower_file(&path, false)?;
    let target_name = target
        .or_else(|| first_target_name(&lowered))
        .ok_or_else(|| Error::Invalid("preview requires a target (e.g. file.lane::table)".into()))?;
    let table_name = first_resolved_table(&lowered, &target_name);

    let (_tmp, scratch) = open_scratch(lowered.project.as_deref()).await?;
    seed_scratch_roots(client, &scratch, &lowered, limit, &ids).await?;

    let opts = LaneRunOpts {
        target: Some(target_name.clone()),
        limit: ids.is_empty().then_some(limit as u64),
        scratch: true,
        ..Default::default()
    };
    let job = run_lowered(&scratch, None, &lowered, &opts).await?;
    let state = scratch.wait(&job).await?;

    let rows =
        query_json_or_empty(&scratch, &format!("SELECT * FROM {} LIMIT {limit}", quote_ident(&table_name)))
            .await?;
    let err_sql = format!(
        "SELECT job, op, call, attempts, error_type, message, traceback, time, _id \
         FROM fg.errors WHERE job = '{job}' ORDER BY time"
    );
    let errors = query_json_or_empty(&scratch, &err_sql).await?;
    Ok(json!({
        "job": job.to_string(),
        "state": format!("{state:?}").to_lowercase(),
        "target": target_name,
        "rows": rows,
        "errors": errors,
    }))
}

/// Trace a single row's provenance (`_id, _pos, _job, _parent, _call`), `fg.errors`, and `fg.logs`.
pub async fn trace_row(client: &Client, table: &str, row_id: &str) -> Result<Value> {
    let (q_table, esc_id) = (quote_ident(table), escape_sql(row_id));
    let full = format!("SELECT _id, _pos, _job, _parent, _call FROM {q_table} WHERE _id = '{esc_id}'");
    let basic = format!("SELECT _id, _pos, _job FROM {q_table} WHERE _id = '{esc_id}'");
    let star = format!("SELECT * FROM {q_table} WHERE _id = '{esc_id}'");

    let row_batches = match client.sql(&full).await {
        Ok(b) => b,
        Err(_) => match client.sql(&basic).await {
            Ok(b) => b,
            Err(_) => client.sql(&star).await?,
        },
    };
    let row = batches_to_json(&row_batches)?.into_iter().next().unwrap_or(Value::Null);
    let err_sql = format!(
        "SELECT job, op, call, attempts, error_type, message, traceback, time, _id \
         FROM fg.errors WHERE _id = '{esc_id}' ORDER BY time"
    );
    let errors = query_json_or_empty(client, &err_sql).await?;

    let mut jobs = BTreeSet::new();
    let push_job = |j: Option<&Value>, jobs: &mut BTreeSet<String>| {
        if let Some(s) = j.and_then(Value::as_str).filter(|s| !s.is_empty() && *s != "-") {
            jobs.insert(s.to_owned());
        }
    };
    push_job(row.get("_job"), &mut jobs);
    errors.iter().for_each(|e| push_job(e.get("job"), &mut jobs));
    let logs = if jobs.is_empty() {
        vec![]
    } else {
        let in_list = jobs.iter().map(|j| format!("'{}'", escape_sql(j))).collect::<Vec<_>>().join(", ");
        let sql = format!(
            "SELECT job, op, worker, time, stream, line FROM fg.logs WHERE job IN ({in_list}) ORDER BY time"
        );
        query_json_or_empty(client, &sql).await?
    };
    Ok(json!({ "table": table, "id": row_id, "row": row, "errors": errors, "logs": logs }))
}

/// Submit an already-lowered `.tlane`/`.trun` graph to `client` (shared by `fg` CLI and `fg-py`).
pub async fn run_lowered(
    client: &Client,
    report: Option<&CheckReport>,
    lowered: &Lowered,
    opts: &LaneRunOpts,
) -> Result<JobId> {
    run_lowered_in(client, Path::new("."), report, lowered, opts).await
}

async fn run_lowered_in(
    client: &Client,
    base_dir: &Path,
    report: Option<&CheckReport>,
    lowered: &Lowered,
    opts: &LaneRunOpts,
) -> Result<JobId> {
    if !lowered.fallback_stores.is_empty() {
        return Err(Error::Invalid(format!(
            "fallback store runtime reads are not yet supported (configured fallback = {:?})",
            lowered.fallback_stores
        )));
    }
    let mut graph = lowered.graph.clone();
    let mut ropts = RunOptions::default();
    if let Some(t) = &opts.target {
        match fg_lane::resolve_target(lowered, t) {
            fg_lane::ResolvedTarget::Run(r) => {
                let spec = &lowered.runs[&r];
                (graph.targets, ropts) = (spec.targets.clone(), spec.options.clone());
            }
            fg_lane::ResolvedTarget::Targets(ts) => graph.targets = ts,
        }
    }
    // Prune graph, tables, seeds, ops, and workers to only what is reachable from `graph.targets`.
    let (reachable_ops, reachable_tables) = prune_graph_to_targets(&mut graph, &lowered.tables);
    let pruned_lowered = prune_lowered(lowered, &reachable_tables);
    let pruned_report = report.map(|rep| prune_report(rep, &reachable_ops));
    let active_report = pruned_report.as_ref();

    check_overwrite_guards(client, &pruned_lowered, &opts.replace, &opts.refresh).await?;
    seed_tables(client, &pruned_lowered, &opts.replace).await?;
    for (name, node) in &graph.nodes {
        if let (Name::Writer { table, source }, Node::Writer { column, .. }) = (name, node) {
            let options = lowered.table_options.get(table).cloned().unwrap_or_default();
            let mut mini = fg_logic::ir::GraphSpec::default();
            mini.nodes.insert(name.clone(), node.clone());
            let rpc = Rpc::DefineWriter {
                table: table.clone(),
                source: source.clone(),
                column: column.clone(),
                options,
                ir: mini.encode(),
            };
            client.rpc(rpc, vec![]).await?;
        } else if let (Name::View(v), Node::View { sql, params }) = (name, node)
            && !v.starts_with('_')
            && !graph.targets.contains(&Target::Table(v.clone()))
        {
            let rpc = Rpc::DefineView {
                name: v.clone(),
                sql: sql.clone(),
                params: params.clone(),
                ir: None,
            };
            let _ = client.rpc(rpc, vec![]).await;
        }
    }
    if let Some(lim) = opts.limit {
        ropts.limit = Some(lim);
    }
    ropts.follow |= opts.follow;
    ropts.keep.extend(
        opts.keep.iter().map(|k| lowered.table_names.get(k).cloned().unwrap_or_else(|| k.clone())),
    );
    ropts.refresh.extend(
        opts.refresh.iter().map(|r| lowered.table_names.get(r).cloned().unwrap_or_else(|| r.clone())),
    );
    if let Some(tag) = &opts.tag {
        ropts.tag = Some(tag.clone());
    }
    let mut meta = JobMeta {
        targets: graph.targets.iter().map(|t| format!("{t:?}")).collect(),
        ops: active_report.map_or_else(Vec::new, |rep| {
            rep.ops
                .values()
                .map(|o| fg_model::fleet::Op {
                    op_key: o.op_key,
                    name: o.local_name.clone(),
                    code_hash: o.op_key.to_string(),
                    packages: Some("[]".into()),
                    reaches: Some(serde_json::to_string(&o.reached).unwrap_or_else(|_| "[]".into())),
                    init: None,
                    args: None,
                    defined_in_job: None,
                    doc: None,
                    returns: None,
                    defined: fg_model::record::Time(0),
                })
                .collect()
        }),
        ..JobMeta::default()
    };
    // Prune workers to only reachable ops (keeping catch-all workers with empty ops).
    let mut workers: Vec<_> = lowered
        .workers
        .iter()
        .filter_map(|w| {
            if w.ops.is_empty() {
                return Some(w.clone());
            }
            let ops: Vec<_> = w.ops.iter().filter(|l| reachable_ops.contains(&l.op)).cloned().collect();
            (!ops.is_empty()).then(|| {
                let mut nw = w.clone();
                nw.ops = ops;
                nw
            })
        })
        .collect();
    let mut extra_env_files = vec![];
    if let Some(rep) = active_report {
        extra_env_files = crate::py_deps::resolve_job_envs(base_dir, rep, &mut workers)?;
    }
    let mut batches = vec![];
    if (client.is_remote() || !extra_env_files.is_empty())
        && let Some(rep) = active_report
        && let Some((hash, batch)) = build_py_bundle_batch_with_extra(base_dir, rep, extra_env_files)?
    {
        meta.bundle = Some(hash);
        batches.push(batch);
    }
    let submit = Submit {
        ir: graph.encode(),
        options: ropts,
        workers,
        meta,
    };
    match client.rpc(Rpc::Run(Box::new(submit)), batches).await?.0 {
        Reply::Job(job) => Ok(job),
        other => Err(unexpected(&other)),
    }
}

async fn open_scratch(project: Option<&str>) -> Result<(tempfile::TempDir, Embed)> {
    let dir = tempfile::tempdir().map_err(|e| Error::Failed(format!("scratch dir: {e}")))?;
    let store = dir.path().display().to_string();
    let embed = Embed::open(Config::at(&store).await?).await?;
    let proj = project.unwrap_or("scratch").to_owned();
    embed.rpc(Rpc::Open { project: proj, store: Some(store) }, vec![]).await?;
    Ok((dir, embed))
}

async fn seed_scratch_roots(
    prod: &Client,
    scratch: &Embed,
    lowered: &Lowered,
    limit: usize,
    ids: &[String],
) -> Result<()> {
    for tinit in &lowered.tables {
        if !tinit.literal_rows.is_empty() || lowered.seeds.contains_key(&tinit.name) {
            continue;
        }
        let q = quote_ident(&tinit.name);
        let sql = if ids.is_empty() {
            format!("SELECT * FROM {q} LIMIT {limit}")
        } else {
            let list = ids.iter().map(|i| format!("'{}'", escape_sql(i))).collect::<Vec<_>>().join(", ");
            format!("SELECT * FROM {q} WHERE _id IN ({list})")
        };
        let rows = query_json_or_empty(prod, &sql).await?;
        if rows.is_empty() {
            continue;
        }
        let cleaned: Vec<Value> = rows
            .into_iter()
            .map(|mut v| {
                if let Some(m) = v.as_object_mut() {
                    if !m.contains_key("id")
                        && let Some(id) = m.get("_id").cloned()
                    {
                        m.insert("id".into(), id);
                    }
                    m.retain(|k, _| !k.starts_with('_'));
                }
                v
            })
            .collect();
        let batch = json_values_to_batch(&cleaned)?;
        let rpc = Rpc::Define { table: tinit.name.clone(), options: tinit.options.clone() };
        scratch.rpc(rpc, vec![batch]).await?;
    }
    Ok(())
}

async fn query_json_or_empty(client: &Client, sql: &str) -> Result<Vec<Value>> {
    client.sql(sql).await.map_or_else(|_| Ok(vec![]), |b| batches_to_json(&b))
}

fn node_op_name(node: &Node) -> Option<&str> {
    match node {
        Node::Column { op, .. }
        | Node::Rows { op, .. }
        | Node::Value { op, .. }
        | Node::Actor { op, .. } => Some(&op.name),
        Node::Writer { .. } | Node::View { .. } => None,
    }
}

fn prune_graph_to_targets(
    graph: &mut fg_logic::ir::GraphSpec,
    tables: &[fg_lane::TableInit],
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut by_table: BTreeMap<String, Vec<Name>> = BTreeMap::new();
    let mut all_tables: BTreeSet<String> = BTreeSet::new();
    for n in graph.nodes.keys() {
        if let Some(t) = n.table() {
            all_tables.insert(t.to_owned());
            by_table.entry(t.to_owned()).or_default().push(n.clone());
        }
    }
    for t in tables {
        all_tables.insert(t.name.clone());
    }
    if graph.targets.is_empty() {
        let ops = graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect();
        return (ops, all_tables);
    }
    let mut keep: BTreeSet<Name> = BTreeSet::new();
    let mut keep_tables: BTreeSet<String> = BTreeSet::new();
    let mut stack: Vec<Name> = Vec::new();
    let push_table = |t: &str, stack: &mut Vec<Name>| {
        if let Some(ns) = by_table.get(t) {
            stack.extend(ns.iter().cloned());
        }
    };
    for tgt in &graph.targets {
        match tgt {
            Target::Table(t) => {
                keep_tables.insert(t.clone());
                push_table(t, &mut stack);
            }
            Target::Column { table, column } => {
                keep_tables.insert(table.clone());
                stack.push(Name::Column { table: table.clone(), column: column.clone() });
            }
            Target::Value(v) => stack.push(Name::Value(v.clone())),
            Target::Writer { table, source } => {
                keep_tables.insert(table.clone());
                keep_tables.insert(source.clone());
                stack.push(Name::Writer { table: table.clone(), source: source.clone() });
            }
        }
    }
    while let Some(name) = stack.pop() {
        if !keep.insert(name.clone()) {
            continue;
        }
        if let Some(t) = name.table() {
            keep_tables.insert(t.to_owned());
        }
        if let Name::Writer { source, .. } = &name {
            let src = source.split('@').next().unwrap_or(source);
            keep_tables.insert(src.to_owned());
            push_table(src, &mut stack);
        }
        if let Some(node) = graph.nodes.get(&name) {
            if let Node::Rows { over: Some(t), .. } = node {
                keep_tables.insert(t.clone());
                push_table(t, &mut stack);
            }
            for s in node.streams() {
                keep_tables.insert(s.to_owned());
                push_table(s, &mut stack);
            }
            for param in node.params().values() {
                if let fg_logic::ir::Param::Stream { table, .. }
                | fg_logic::ir::Param::Result { table, .. } = param
                {
                    keep_tables.insert(table.clone());
                    push_table(table, &mut stack);
                }
            }
        }
        for dep in graph.deps(&name) {
            if let Some(t) = dep.table() {
                keep_tables.insert(t.to_owned());
            }
            if !keep.contains(&dep) {
                stack.push(dep);
            }
        }
        if let Some(t) = name.table()
            && let Some(ns) = by_table.get(t)
        {
            for n in ns {
                if !matches!(n, Name::Column { .. }) && !keep.contains(n) {
                    stack.push(n.clone());
                }
            }
        }
        if let Some(Node::View { sql, .. }) = graph.nodes.get(&name) {
            for t in &all_tables {
                if sql.contains(t.as_str()) {
                    keep_tables.insert(t.clone());
                    if let Some(ns) = by_table.get(t.as_str()) {
                        for n in ns {
                            if !keep.contains(n) {
                                stack.push(n.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    graph.nodes.retain(|n, _| keep.contains(n));
    graph.groups.retain(|_, members| {
        members.retain(|n| keep.contains(n));
        !members.is_empty()
    });
    let mut ops = BTreeSet::new();
    for node in graph.nodes.values() {
        if let Some(op) = node_op_name(node) {
            ops.insert(op.to_owned());
        }
    }
    (ops, keep_tables)
}

fn prune_lowered(lowered: &Lowered, keep_tables: &BTreeSet<String>) -> Lowered {
    let mut out = lowered.clone();
    out.tables.retain(|t| keep_tables.contains(&t.name));
    out.seeds.retain(|t, _| keep_tables.contains(t));
    out.table_options.retain(|t, _| keep_tables.contains(t));
    out
}

/// Computes the reachable op names for a lowered `.tlane`/`.trun` graph (or all ops if no targets).
pub fn reachable_ops_for_lowered(lowered: &Lowered) -> BTreeSet<String> {
    let mut g = lowered.graph.clone();
    if !lowered.runs.is_empty() {
        g.targets.clear();
        for spec in lowered.runs.values() {
            g.targets.extend(spec.targets.iter().cloned());
        }
    }
    prune_graph_to_targets(&mut g, &lowered.tables).0
}

fn prune_report(report: &CheckReport, reachable_ops: &BTreeSet<String>) -> CheckReport {
    let mut out = report.clone();
    out.ops.retain(|name, info| reachable_ops.contains(name) || reachable_ops.contains(&info.local_name));
    out
}

fn first_target_name(lowered: &Lowered) -> Option<String> {
    lowered.graph.targets.iter().next().map(|t| match t {
        Target::Table(s) | Target::Value(s) => s.clone(),
        Target::Column { table, column } => format!("{table}.{column}"),
        Target::Writer { table, .. } => table.clone(),
    })
}

fn format_diags(diags: Vec<fg_lane::Diag>) -> Error {
    let lines: Vec<_> = diags
        .into_iter()
        .map(|d| {
            if d.span.line > 0 {
                format!("{}:{}: {}", d.span.line, d.span.col, d.message)
            } else {
                format!("{}..{}: {}", d.span.start, d.span.end, d.message)
            }
        })
        .collect();
    Error::Invalid(lines.join("\n"))
}

/// Collects all local `.py` files referenced by `report.ops` (plus transitively reached local
/// imports via `fg_lane::op_key_for_path`), skipping `github:`/`git:` remote sources.
/// Returns deterministic, sorted `(rel_path, bytes)` pairs ready to attach to remote `Submit` jobs.
pub fn bundle_local_py_files(base_dir: &Path, report: &CheckReport) -> Result<Vec<(String, Vec<u8>)>> {
    let base_canon = std::fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
    let base = base_canon
        .ancestors()
        .find(|a| a.join("fg.toml").is_file())
        .map(Path::to_path_buf)
        .unwrap_or(base_canon);
    let mut bundled: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut insert_file = |p: &Path| -> Result<()> {
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if !canon.is_file() {
            return Ok(());
        }
        let rel = canon
            .strip_prefix(&base)
            .or_else(|_| p.strip_prefix(base_dir))
            .ok()
            .or_else(|| canon.file_name().map(Path::new))
            .unwrap_or(&canon)
            .to_string_lossy()
            .replace('\\', "/");
        let rel = rel.strip_prefix("./").unwrap_or(&rel).to_owned();
        if !bundled.contains_key(&rel) {
            let bytes = std::fs::read(&canon)
                .map_err(|e| Error::Failed(format!("read python file {}: {e}", canon.display())))?;
            bundled.insert(rel, bytes);
        }
        // Include parent package `__init__.py` files under `base` so dotted imports work in the bundle.
        let mut dir = canon.parent();
        while let Some(d) = dir {
            if !d.starts_with(&base) || d == base {
                break;
            }
            let init = d.join("__init__.py");
            if init.is_file()
                && let Ok(irel) = init.strip_prefix(&base)
            {
                let key = irel.to_string_lossy().replace('\\', "/");
                if !bundled.contains_key(&key) {
                    let bytes = std::fs::read(&init)
                        .map_err(|e| Error::Failed(format!("read python file {}: {e}", init.display())))?;
                    bundled.insert(key, bytes);
                }
            }
            dir = d.parent();
        }
        Ok(())
    };

    for op in report.ops.values() {
        if op.source.starts_with("github:")
            || op.source.starts_with("git:")
            || op.source.starts_with("http://")
            || op.source.starts_with("https://")
        {
            continue;
        }
        let resolved = if !op.resolved_path.as_os_str().is_empty() && op.resolved_path.exists() {
            op.resolved_path.clone()
        } else {
            let Ok(r) = fg_lane::resolve_py_source(&op.source, base_dir) else {
                continue;
            };
            r
        };
        if resolved.is_dir() {
            let mut files: Vec<PathBuf> = std::fs::read_dir(&resolved)
                .map_err(|e| Error::Failed(format!("read python dir {}: {e}", resolved.display())))?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| matches!(p.extension().and_then(|s| s.to_str()), Some("py" | "pyi")))
                .collect();
            files.sort();
            for f in files {
                insert_file(&f)?;
            }
        } else {
            insert_file(&resolved)?;
        }
        if let Some((_, reached)) = fg_lane::op_key_for_path(&resolved, &op.py_name) {
            let root = if resolved.is_dir() {
                resolved.as_path()
            } else {
                resolved.parent().unwrap_or(base_dir)
            };
            for label in reached {
                let Some((rel_file, _)) = label.rsplit_once(':') else { continue };
                let cand = [root.join(rel_file), base_dir.join(rel_file), base.join(rel_file)]
                    .into_iter()
                    .find(|p| p.is_file());
                if let Some(p) = cand {
                    insert_file(&p)?;
                }
            }
        }
    }
    Ok(bundled.into_iter().collect())
}

/// Builds a deterministic `.tar.zst` bundle blob and `rpc::BLOBS` batch from local `.py` files.
pub fn build_py_bundle_batch(
    base_dir: &Path,
    report: &CheckReport,
) -> Result<Option<(String, arrow_array::RecordBatch)>> {
    build_py_bundle_batch_with_extra(base_dir, report, vec![])
}

fn build_py_bundle_batch_with_extra(
    base_dir: &Path,
    report: &CheckReport,
    extra: Vec<(String, Vec<u8>)>,
) -> Result<Option<(String, arrow_array::RecordBatch)>> {
    let mut files = bundle_local_py_files(base_dir, report)?;
    let mut seen: BTreeSet<String> = files.iter().map(|(k, _)| k.clone()).collect();
    for (k, v) in extra {
        if seen.insert(k.clone()) {
            files.push((k, v));
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        return Ok(None);
    }
    let bytes = tar_ustar_zst(&files)?;
    let hash = fg_store::blobs::hash(&bytes);
    let h: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::StringArray::from(vec![hash.as_str()]));
    let b: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::LargeBinaryArray::from_iter_values([bytes]));
    let batch = crate::client::blob_frame(h, b, "")?;
    Ok(Some((hash, batch)))
}

fn tar_ustar_zst(files: &[(String, Vec<u8>)]) -> Result<Vec<u8>> {
    let mut tar = Vec::new();
    for (rel, data) in files {
        let mut hdr = [0u8; 512];
        let name = rel.as_bytes();
        if name.len() <= 100 {
            hdr[..name.len()].copy_from_slice(name);
        } else {
            let split = rel
                .rmatch_indices('/')
                .map(|(i, _)| i)
                .find(|&i| i <= 155 && rel.len() - i - 1 <= 100)
                .ok_or_else(|| Error::Invalid(format!("bundle path too long for ustar: {rel}")))?;
            hdr[..rel.len() - split - 1].copy_from_slice(&name[split + 1..]);
            hdr[345..345 + split].copy_from_slice(&name[..split]);
        }
        hdr[100..108].copy_from_slice(b"0000644\0");
        hdr[108..116].copy_from_slice(b"0000000\0");
        hdr[116..124].copy_from_slice(b"0000000\0");
        hdr[124..136].copy_from_slice(format!("{:011o}\0", data.len()).as_bytes());
        hdr[136..148].copy_from_slice(b"00000000000\0");
        hdr[148..156].copy_from_slice(b"        ");
        hdr[156] = b'0';
        hdr[257..263].copy_from_slice(b"ustar\0");
        hdr[263..265].copy_from_slice(b"00");
        let sum: u32 = hdr.iter().map(|&b| b as u32).sum();
        hdr[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&hdr);
        tar.extend_from_slice(data);
        let pad = (512 - (data.len() % 512)) % 512;
        tar.resize(tar.len() + pad, 0);
    }
    tar.resize(tar.len() + 1024, 0);
    zstd::bulk::compress(&tar, 3)
        .map_err(|e| Error::Failed(format!("compress python bundle: {e}")))
}

fn escape_sql(s: &str) -> String {
    s.replace('\'', "''")
}
fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
