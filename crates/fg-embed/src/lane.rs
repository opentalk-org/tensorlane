//! Shared `.lane` check, plan, run, preview, trace, and JSON-batch helpers for `fg` CLI and `fg-py`.

use crate::lane_seed::seed_tables;
use crate::{Client, Config, Embed, unexpected};
use arrow_array::{Array, ArrayRef, LargeBinaryArray, RecordBatch, StringArray, cast::AsArray};
use fg_logic::ir::{GraphSpec, Name, Node, Param, Target};
use fg_model::fleet::Op;
use fg_model::ids::{JobId, Key};
use fg_model::record::Time;
use fg_model::rpc::{JobMeta, Reply, Rpc, RunOptions, Submit};
use fg_model::{Error, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
pub fn check_file(path: &Path, strict: bool) -> Result<CheckReport> {
    check_file_with_vars(path, strict, &[])
}
pub fn check_file_with_vars(path: &Path, strict: bool, vars: &[PathBuf]) -> Result<CheckReport> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    resolved.vars.merge(load_tvar_files(vars)?);
    fg_lane::check(&resolved, strict).map_err(format_diags)
}
pub fn check_str(src: &str, base_dir: &Path, strict: bool) -> Result<CheckReport> {
    let file = fg_lane::parse(src).map_err(|e| Error::Invalid(e.to_string()))?;
    let mut resolved = fg_lane::resolve_file(file).map_err(|e| Error::Invalid(e.to_string()))?;
    resolved.entry = base_dir.join("<inline>.lane");
    fg_lane::check(&resolved, strict).map_err(format_diags)
}
pub fn lower_file(path: &Path, strict: bool) -> Result<(CheckReport, Lowered)> {
    lower_file_with_project(path, strict, &[], None)
}
pub fn lower_file_with_vars(path: &Path, strict: bool, vars: &[PathBuf]) -> Result<(CheckReport, Lowered)> {
    lower_file_with_project(path, strict, vars, None)
}
pub fn lower_file_with_project(
    path: &Path,
    strict: bool,
    vars: &[PathBuf],
    project: Option<&str>,
) -> Result<(CheckReport, Lowered)> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    let extra = load_tvar_files(vars)?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, strict).map_err(format_diags)?;
    Ok((report.clone(), fg_lane::lower_with_project(&resolved, &report, &extra, project)))
}
pub async fn plan_file(client: &Client, path: &Path, target: Option<&str>) -> Result<PlanReport> {
    plan_file_with_vars(client, path, target, &[]).await
}
pub async fn plan_file_with_vars(
    client: &Client,
    path: &Path,
    target: Option<&str>,
    vars: &[PathBuf],
) -> Result<PlanReport> {
    let (_, lowered) = lower_file_with_vars(path, false, vars)?;
    plan_lowered(client, &lowered, path.parent(), target).await
}

fn extract_name_keys(batches: &[RecordBatch], out: &mut Vec<(String, Key)>) {
    for b in batches {
        let (ns, ks) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !ns.is_null(i)
                && !ks.is_null(i)
                && let Ok(k) = ks.value(i).parse::<Key>()
            {
                out.push((ns.value(i).to_owned(), k));
            }
        }
    }
}

pub async fn plan_lowered(
    c: &Client,
    low: &Lowered,
    base: Option<&Path>,
    tgt: Option<&str>,
) -> Result<PlanReport> {
    let ops_b = c.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await?;
    let rec_b = c.sql("SELECT table_name, column, op_key FROM fg.recipes WHERE current = true").await?;
    let mut stored_ops = Vec::new();
    let call_sql =
        "SELECT op, op_key FROM fg.calls WHERE status IN ('succeeded', 'cached') ORDER BY finished";
    if let Ok(calls) = c.sql(call_sql).await {
        extract_name_keys(&calls, &mut stored_ops);
    }
    extract_name_keys(&ops_b, &mut stored_ops);
    let mut stored_recipes = Vec::new();
    for b in &rec_b {
        let (ts, cs, ks) =
            (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>(), b.column(2).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !ts.is_null(i)
                && !cs.is_null(i)
                && !ks.is_null(i)
                && let Ok(k) = ks.value(i).parse::<Key>()
            {
                stored_recipes.push((ts.value(i).to_owned(), cs.value(i).to_owned(), k));
            }
        }
    }
    if let Ok(tbls) = c.sql("SELECT name, kind, rows FROM fg.tables").await {
        for b in &tbls {
            let ns = b.column(0).as_string::<i32>();
            for i in 0..b.num_rows() {
                if !ns.is_null(i) {
                    stored_recipes.push((ns.value(i).to_owned(), String::new(), Key::default()));
                }
            }
        }
    }
    if let Some(uri) = low.default_store.as_deref() {
        let res = if !uri.contains("://") && Path::new(uri).is_relative() {
            base.map_or_else(|| uri.to_owned(), |p| p.join(uri).display().to_string())
        } else {
            uri.to_owned()
        };
        stored_recipes.extend(crate::lane_status::load_stored_view_keys(&res, None, &mut []).await);
    }
    Ok(fg_lane::plan_diff(low, tgt, &stored_ops, &stored_recipes))
}
pub async fn run_file(client: &Client, path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    if opts.scratch {
        return run_scratch(path, opts).await;
    }
    let (report, lowered) = lower_file_with_project(path, false, &opts.var_files, opts.project.as_deref())?;
    let base = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    run_lowered_in(client, base, Some(&report), &lowered, &opts).await
}
pub async fn run_scratch(path: &Path, opts: LaneRunOpts) -> Result<JobId> {
    let (report, lowered) = lower_file_with_project(path, false, &opts.var_files, opts.project.as_deref())?;
    run_lowered_scratch(Some(&report), &lowered, &opts).await
}
pub async fn run_lowered_scratch(
    rep: Option<&CheckReport>,
    low: &Lowered,
    opts: &LaneRunOpts,
) -> Result<JobId> {
    let (_tmp, scratch) = open_scratch(low.project.as_deref()).await?;
    let job = run_lowered(&scratch, rep, low, opts).await?;
    scratch.wait(&job).await?;
    Ok(job)
}
/// Trace a single row's provenance (`_id, _pos, _job, _parent, _call`), `fg.errors`, and `fg.logs`.
pub async fn trace_row(client: &Client, table: &str, row_id: &str) -> Result<Value> {
    let (qt, esc) = (quote_ident(table), escape_sql(row_id));
    let q = |cols: &str| format!("SELECT {cols} FROM {qt} WHERE _id = '{esc}'");
    let row_b = match client.sql(&q("_id, _pos, _job, _parent, _call")).await {
        Ok(b) => b,
        Err(_) => match client.sql(&q("_id, _pos, _job")).await {
            Ok(b) => b,
            Err(_) => client.sql(&q("*")).await?,
        },
    };
    let row = batches_to_json(&row_b)?.into_iter().next().unwrap_or(Value::Null);
    let esql = format!(
        "SELECT job, op, call, attempts, error_type, message, traceback, time, _id FROM fg.errors WHERE _id = '{esc}' ORDER BY time"
    );
    let errors = query_json_or_empty(client, &esql).await?;
    let jobs: BTreeSet<String> = std::iter::once(row.get("_job"))
        .chain(errors.iter().map(|e| e.get("job")))
        .filter_map(|j| j.and_then(Value::as_str).filter(|s| !s.is_empty() && *s != "-").map(str::to_owned))
        .collect();
    let logs = if jobs.is_empty() {
        vec![]
    } else {
        let list = jobs.iter().map(|j| format!("'{}'", escape_sql(j))).collect::<Vec<_>>().join(", ");
        let lsql = format!(
            "SELECT job, op, worker, time, stream, line FROM fg.logs WHERE job IN ({list}) ORDER BY time"
        );
        query_json_or_empty(client, &lsql).await?
    };
    Ok(json!({ "table": table, "id": row_id, "row": row, "errors": errors, "logs": logs }))
}
pub async fn run_lowered(c: &Client, r: Option<&CheckReport>, l: &Lowered, o: &LaneRunOpts) -> Result<JobId> {
    run_lowered_in(c, Path::new("."), r, l, o).await
}

async fn run_lowered_in(
    client: &Client,
    base: &Path,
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
    let (mut graph, mut ropts) = (lowered.graph.clone(), RunOptions::default());
    if let Some(t) = &opts.target {
        match fg_lane::resolve_target(lowered, t) {
            fg_lane::ResolvedTarget::Run(r) => {
                (graph.targets, ropts) = (lowered.runs[&r].targets.clone(), lowered.runs[&r].options.clone())
            }
            fg_lane::ResolvedTarget::Targets(ts) => graph.targets = ts,
        }
    }
    let (reach_ops, reach_tbls) = prune_graph_to_targets(&mut graph, &lowered.tables);
    let (pruned_low, pruned_rep) =
        (prune_lowered(lowered, &reach_tbls), report.map(|r| prune_report(r, &reach_ops)));
    let active_rep = pruned_rep.as_ref();
    check_overwrite_guards(client, &pruned_low, &opts.replace, &opts.refresh).await?;
    seed_tables(client, &pruned_low, &opts.replace).await?;
    for (name, node) in &graph.nodes {
        if let (Name::Writer { table, source }, Node::Writer { column, .. }) = (name, node) {
            let mut mini = GraphSpec::default();
            mini.nodes.insert(name.clone(), node.clone());
            let (table, source, column) = (table.clone(), source.clone(), column.clone());
            let options = lowered.table_options.get(&table).cloned().unwrap_or_default();
            client
                .rpc(Rpc::DefineWriter { table, source, column, options, ir: mini.encode() }, vec![])
                .await?;
        }
    }
    for (name, node) in &lowered.graph.nodes {
        if let (Name::View(v), Node::View { sql, params }) = (name, node)
            && !v.starts_with('_')
            && !graph.targets.contains(&Target::Table(v.clone()))
        {
            let rpc = Rpc::DefineView { name: v.clone(), sql: sql.clone(), params: params.clone(), ir: None };
            let _ = client.rpc(rpc, vec![]).await;
        }
    }
    ropts.limit = opts.limit.or(ropts.limit);
    ropts.follow |= opts.follow;
    ropts.tag = opts.tag.clone().or(ropts.tag);
    let map_n = |k: &String| lowered.table_names.get(k).cloned().unwrap_or_else(|| k.clone());
    ropts.keep.extend(opts.keep.iter().map(map_n));
    ropts.refresh.extend(opts.refresh.iter().map(map_n));
    let mk_op = |o: &fg_lane::OpInfo| Op {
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
        defined: Time(0),
    };
    let mut meta = JobMeta {
        targets: graph.targets.iter().map(|t| format!("{t:?}")).collect(),
        ops: active_rep.map_or_else(Vec::new, |r| r.ops.values().map(mk_op).collect()),
        ..JobMeta::default()
    };
    let mut workers: Vec<_> = lowered
        .workers
        .iter()
        .filter_map(|w| {
            if w.ops.is_empty() {
                return Some(w.clone());
            }
            let ops: Vec<_> = w.ops.iter().filter(|l| reach_ops.contains(&l.op)).cloned().collect();
            (!ops.is_empty()).then(|| fg_model::rpc::WorkerDef { ops, ..w.clone() })
        })
        .collect();
    let extra =
        active_rep.map_or_else(|| Ok(vec![]), |r| crate::py_deps::resolve_job_envs(base, r, &mut workers))?;
    let mut batches = vec![];
    if (client.is_remote() || !extra.is_empty())
        && let Some(r) = active_rep
        && let Some((h, b)) = build_py_bundle_batch_with_extra(base, r, extra)?
    {
        meta.bundle = Some(h);
        batches.push(b);
    }
    let keep_targets = ropts.keep.clone();
    let submit = Submit { ir: graph.encode(), options: ropts, workers, meta };
    match client.rpc(Rpc::Run(Box::new(submit)), batches).await?.0 {
        Reply::Job(job) => {
            if !client.is_remote() {
                record_ve_run_metadata(client, base, &pruned_low, active_rep, &keep_targets, job).await;
            }
            Ok(job)
        }
        other => Err(unexpected(&other)),
    }
}
fn resolve_ve_store(base: &Path, low: &Lowered) -> Option<String> {
    let home = || {
        let p = low.project.as_deref()?;
        std::env::var("HOME").ok().map(|h| Path::new(&h).join(".fieldgraph").join(p).display().to_string())
    };
    let raw = low
        .default_store
        .clone()
        .or_else(|| std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty()))
        .or_else(home)?;
    if ["http://", "https://"].iter().any(|p| raw.starts_with(p)) {
        return None;
    }
    let rel = !raw.contains("://") && Path::new(&raw).is_relative();
    Some(if rel { base.join(&raw).display().to_string() } else { raw })
}
fn now_ms() -> i64 {
    std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64
}
/// Snapshot non-system tables of a live `fg run` into `VeEngine` for `fg pin` / `FOR VERSION AS OF`.
pub async fn snapshot_live_run(client: &Client, base: &Path, lowered: &Lowered, job: JobId) {
    let Some(res) = resolve_ve_store(base, lowered) else { return };
    if let Ok(ve) = crate::ve_engine::VeEngine::open(&res).await {
        snapshot_ve_tables(&ve, client, lowered, job, now_ms(), true).await;
    }
}
async fn snapshot_ve_tables(
    ve: &crate::ve_engine::VeEngine,
    client: &Client,
    low: &Lowered,
    job: JobId,
    now: i64,
    prefer_live: bool,
) {
    let ok = |t: &str| !t.starts_with("fg.") && !t.starts_with('_');
    let mut tbls: BTreeMap<String, String> = low
        .seeds
        .iter()
        .filter(|(t, _)| ok(t))
        .map(|(t, s)| (t.clone(), if let TableSeed::Store(u) = s { u.clone() } else { t.clone() }))
        .collect();
    for t in low.tables.iter().filter(|t| ok(&t.name)) {
        tbls.entry(t.name.clone()).or_insert_with(|| t.name.clone());
    }
    for n in low.graph.nodes.keys() {
        if let fg_logic::ir::Name::View(v) = n
            && ok(v)
        {
            tbls.entry(v.clone()).or_insert_with(|| v.clone());
        }
    }
    let mut snap: fg_store::ve_sql::VeRunSnapshot = BTreeMap::new();
    for (tbl, src) in tbls {
        let empty = BTreeMap::new();
        let mut b = if prefer_live {
            vec![]
        } else {
            ve.build_group_bindings(&src, &[], &empty).await.unwrap_or_default()
        };
        if b.is_empty()
            && let Ok(bs) = client.sql(&format!("SELECT * FROM {} LIMIT 10000", quote_ident(&tbl))).await
        {
            let tgt = if prefer_live { format!("{src}@{job}") } else { src.clone() };
            let mut cols = vec![];
            for batch in bs.iter().filter(|b| b.num_rows() > 0) {
                if cols.is_empty() {
                    cols = batch.schema().fields().iter().map(|f| f.name().clone()).collect();
                }
                let _ = ve.upsert_source(&tgt, vec![], Some(batch), now).await;
            }
            if !cols.is_empty() {
                b = ve.build_group_bindings(&tgt, &cols, &empty).await.unwrap_or_default();
            }
        }
        if b.is_empty() && prefer_live {
            b = ve.build_group_bindings(&src, &[], &empty).await.unwrap_or_default();
        }
        if !b.is_empty() {
            snap.insert(tbl.clone(), b.clone());
            for (loc, _) in low.table_names.iter().filter(|(l, s)| *s == &tbl && *l != &tbl) {
                snap.entry(loc.clone()).or_insert_with(|| b.clone());
            }
        }
    }
    if let Ok(p) = serde_json::to_vec(&snap) {
        let (jid, proj) = (job.to_string(), low.project.as_deref().unwrap_or("default"));
        let pinned = ve.catalog.run_snapshot(&jid).await.ok().flatten().is_some_and(|x| x.2);
        let _ =
            fg_store::ve_store::record_run_snapshot(&ve.store, &ve.catalog, &jid, proj, p, pinned, now).await;
    }
}
async fn record_ve_run_metadata(
    client: &Client,
    base: &Path,
    lowered: &Lowered,
    rep: Option<&CheckReport>,
    keep: &[String],
    job: JobId,
) {
    let Some(resolved) = resolve_ve_store(base, lowered) else { return };
    let Ok(ve) = crate::ve_engine::VeEngine::open(&resolved).await else { return };
    let now = now_ms();
    if !keep.is_empty()
        && let Some(rep) = rep
        && let Ok(bs) = client.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await
    {
        let mut pairs = Vec::new();
        extract_name_keys(&bs, &mut pairs);
        let prev: BTreeMap<String, Key> = pairs.into_iter().collect();
        let ops: Vec<_> = rep
            .ops
            .iter()
            .filter_map(|(full, info)| {
                let m = keep.iter().any(|k| k == full || k == &info.local_name || k == "*");
                let old_fn = *prev.get(&info.local_name).or_else(|| prev.get(full))?;
                (m && old_fn != info.op_key)
                    .then_some(fg_model::edge::CommitOp::SetFnKeep { new_fn: info.op_key, old_fn })
            })
            .collect();
        let _ = ve.commit_ops(ops, now).await;
    }
    if !lowered.op_cache_modes.is_empty()
        && let Some(rep) = rep
    {
        let km = ve.catalog.keep_map().await.unwrap_or_default();
        let ops: Vec<_> = rep
            .ops
            .iter()
            .filter_map(|(full, info)| {
                let cm =
                    lowered.op_cache_modes.get(full).or_else(|| lowered.op_cache_modes.get(&info.local_name));
                let mode = match cm {
                    Some(fg_model::edge::CacheMode::Value) => fg_model::edge::FnIndexMode::ValueIndexed,
                    Some(fg_model::edge::CacheMode::Group) => fg_model::edge::FnIndexMode::GroupOnly,
                    _ => return None,
                };
                Some(fg_model::edge::CommitOp::SetFnIndexMode { canon_fn: km.canon_fn(info.op_key), mode })
            })
            .collect();
        let _ = ve.commit_ops(ops, now).await;
    }
    snapshot_ve_tables(&ve, client, lowered, job, now, false).await;
}

async fn open_scratch(project: Option<&str>) -> Result<(tempfile::TempDir, Embed)> {
    let dir = tempfile::tempdir().map_err(|e| Error::Failed(format!("scratch dir: {e}")))?;
    let store = dir.path().display().to_string();
    let embed = Embed::open(Config::at(&store).await?).await?;
    embed
        .rpc(Rpc::Open { project: project.unwrap_or("scratch").to_owned(), store: Some(store) }, vec![])
        .await?;
    Ok((dir, embed))
}
async fn query_json_or_empty(client: &Client, sql: &str) -> Result<Vec<Value>> {
    client.sql(sql).await.map_or_else(|_| Ok(vec![]), |b| batches_to_json(&b))
}
fn node_op_name(node: &Node) -> Option<&str> {
    match node {
        Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. } | Node::Actor { op, .. } => {
            Some(&op.name)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}

fn prune_graph_to_targets(
    graph: &mut GraphSpec,
    tables: &[fg_lane::TableInit],
) -> (BTreeSet<String>, BTreeSet<String>) {
    let (mut by_table, mut all_tables) = (BTreeMap::<String, Vec<Name>>::new(), BTreeSet::new());
    for n in graph.nodes.keys() {
        if let Some(t) = n.table() {
            all_tables.insert(t.to_owned());
            by_table.entry(t.to_owned()).or_default().push(n.clone());
        }
    }
    all_tables.extend(tables.iter().map(|t| t.name.clone()));
    if graph.targets.is_empty() {
        return (
            graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect(),
            all_tables,
        );
    }
    let (mut keep, mut keep_tbls, mut stack) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let touch = |t: &str, kt: &mut BTreeSet<String>, st: &mut Vec<Name>| {
        kt.insert(t.to_owned());
        if let Some(ns) = by_table.get(t) {
            st.extend(ns.iter().cloned());
        }
    };
    for tgt in &graph.targets {
        match tgt {
            Target::Table(t) => touch(t, &mut keep_tbls, &mut stack),
            Target::Column { table, column } => {
                keep_tbls.insert(table.clone());
                stack.push(Name::Column { table: table.clone(), column: column.clone() });
            }
            Target::Value(v) => stack.push(Name::Value(v.clone())),
            Target::Writer { table, source } => {
                keep_tbls.extend([table.clone(), source.clone()]);
                stack.push(Name::Writer { table: table.clone(), source: source.clone() });
            }
        }
    }
    while let Some(name) = stack.pop() {
        if !keep.insert(name.clone()) {
            continue;
        }
        if let Some(t) = name.table() {
            keep_tbls.insert(t.to_owned());
        }
        if let Name::Writer { source, .. } = &name {
            touch(source.split('@').next().unwrap_or(source), &mut keep_tbls, &mut stack);
        }
        if let Some(node) = graph.nodes.get(&name) {
            if let Node::Rows { over: Some(t), .. } = node {
                touch(t, &mut keep_tbls, &mut stack);
            }
            node.streams().iter().for_each(|s| touch(s, &mut keep_tbls, &mut stack));
            for p in node.params().values() {
                if let Param::Stream { table, .. } | Param::Result { table, .. } = p {
                    touch(table, &mut keep_tbls, &mut stack);
                }
            }
            if let Node::View { sql, .. } = node {
                all_tables
                    .iter()
                    .filter(|t| sql.contains(t.as_str()))
                    .for_each(|t| touch(t, &mut keep_tbls, &mut stack));
            }
        }
        for dep in graph.deps(&name) {
            if let Some(t) = dep.table() {
                keep_tbls.insert(t.to_owned());
            }
            if !keep.contains(&dep) {
                stack.push(dep);
            }
        }
        if let Some(t) = name.table()
            && let Some(ns) = by_table.get(t)
        {
            stack.extend(
                ns.iter().filter(|n| !matches!(n, Name::Column { .. }) && !keep.contains(*n)).cloned(),
            );
        }
    }
    graph.nodes.retain(|n, _| keep.contains(n));
    graph.groups.retain(|_, ms| {
        ms.retain(|n| keep.contains(n));
        !ms.is_empty()
    });
    (graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect(), keep_tbls)
}

fn prune_lowered(lowered: &Lowered, keep_tables: &BTreeSet<String>) -> Lowered {
    let mut out = lowered.clone();
    out.tables.retain(|t| keep_tables.contains(&t.name));
    out.seeds.retain(|t, _| keep_tables.contains(t));
    out.table_options.retain(|t, _| keep_tables.contains(t));
    out
}
pub fn reachable_ops_for_lowered(lowered: &Lowered) -> BTreeSet<String> {
    let mut g = lowered.graph.clone();
    if !lowered.runs.is_empty() {
        g.targets = lowered.runs.values().flat_map(|s| s.targets.iter().cloned()).collect();
    }
    prune_graph_to_targets(&mut g, &lowered.tables).0
}
fn prune_report(report: &CheckReport, reachable_ops: &BTreeSet<String>) -> CheckReport {
    let mut out = report.clone();
    out.ops.retain(|name, info| reachable_ops.contains(name) || reachable_ops.contains(&info.local_name));
    out
}
fn format_diags(diags: Vec<fg_lane::Diag>) -> Error {
    let f = |d: fg_lane::Diag| {
        if d.span.line > 0 {
            format!("{}:{}: {}", d.span.line, d.span.col, d.message)
        } else {
            format!("{}..{}: {}", d.span.start, d.span.end, d.message)
        }
    };
    Error::Invalid(diags.into_iter().map(f).collect::<Vec<_>>().join("\n"))
}

/// Collects all local `.py` files referenced by `report.ops` (plus transitively reached local
/// imports via `fg_lane::op_key_for_path`), skipping `github:`/`git:` remote sources.
pub fn bundle_local_py_files(base_dir: &Path, report: &CheckReport) -> Result<Vec<(String, Vec<u8>)>> {
    let bc = std::fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
    let base = bc.ancestors().find(|a| a.join("fg.toml").is_file()).map(Path::to_path_buf).unwrap_or(bc);
    let mut bundled: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut add = |key: String, path: &Path| -> Result<()> {
        if !bundled.contains_key(&key) {
            let b = std::fs::read(path)
                .map_err(|e| Error::Failed(format!("read python file {}: {e}", path.display())))?;
            bundled.insert(key, b);
        }
        Ok(())
    };
    let mut insert_file = |p: &Path| -> Result<()> {
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if !canon.is_file() {
            return Ok(());
        }
        let rp = canon
            .strip_prefix(&base)
            .or_else(|_| p.strip_prefix(base_dir))
            .ok()
            .or_else(|| canon.file_name().map(Path::new))
            .unwrap_or(&canon);
        let rel = rp.to_string_lossy().replace('\\', "/");
        add(rel.strip_prefix("./").unwrap_or(&rel).to_owned(), &canon)?;
        let mut dir = canon.parent();
        while let Some(d) = dir
            && d.starts_with(&base)
            && d != base
        {
            let init = d.join("__init__.py");
            if init.is_file()
                && let Ok(r) = init.strip_prefix(&base)
            {
                add(r.to_string_lossy().replace('\\', "/"), &init)?;
            }
            dir = d.parent();
        }
        Ok(())
    };
    for op in report.ops.values() {
        if ["github:", "git:", "http://", "https://"].iter().any(|p| op.source.starts_with(p)) {
            continue;
        }
        let resolved = if !op.resolved_path.as_os_str().is_empty() && op.resolved_path.exists() {
            op.resolved_path.clone()
        } else {
            let Ok(r) = fg_lane::resolve_py_source(&op.source, base_dir) else { continue };
            r
        };
        if resolved.is_dir() {
            let mut files: Vec<_> = std::fs::read_dir(&resolved)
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
            let root =
                if resolved.is_dir() { resolved.as_path() } else { resolved.parent().unwrap_or(base_dir) };
            for label in reached {
                let Some((rf, _)) = label.rsplit_once(':') else { continue };
                if let Some(p) =
                    [root.join(rf), base_dir.join(rf), base.join(rf)].into_iter().find(|p| p.is_file())
                {
                    insert_file(&p)?;
                }
            }
        }
    }
    Ok(bundled.into_iter().collect())
}

type Extra = Vec<(String, Vec<u8>)>;
pub fn build_py_bundle_batch(base_dir: &Path, report: &CheckReport) -> Result<Option<(String, RecordBatch)>> {
    build_py_bundle_batch_with_extra(base_dir, report, vec![])
}
fn build_py_bundle_batch_with_extra(
    base: &Path,
    rep: &CheckReport,
    extra: Extra,
) -> Result<Option<(String, RecordBatch)>> {
    let mut map: BTreeMap<String, Vec<u8>> = bundle_local_py_files(base, rep)?.into_iter().collect();
    for (k, v) in extra {
        map.entry(k).or_insert(v);
    }
    if map.is_empty() {
        return Ok(None);
    }
    let bytes = tar_ustar_zst(&map.into_iter().collect::<Vec<_>>())?;
    let hash = fg_store::blobs::hash(&bytes);
    let h: ArrayRef = Arc::new(StringArray::from(vec![hash.as_str()]));
    let b: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values([bytes]));
    Ok(Some((hash, crate::client::blob_frame(h, b, "")?)))
}
fn tar_ustar_zst(files: &[(String, Vec<u8>)]) -> Result<Vec<u8>> {
    let mut tar = Vec::new();
    for (rel, data) in files {
        let (mut hdr, name) = ([0u8; 512], rel.as_bytes());
        if name.len() <= 100 {
            hdr[..name.len()].copy_from_slice(name);
        } else {
            let err = || Error::Invalid(format!("bundle path too long for ustar: {rel}"));
            let s = rel
                .rmatch_indices('/')
                .map(|(i, _)| i)
                .find(|&i| i <= 155 && rel.len() - i - 1 <= 100)
                .ok_or_else(err)?;
            hdr[..rel.len() - s - 1].copy_from_slice(&name[s + 1..]);
            hdr[345..345 + s].copy_from_slice(&name[..s]);
        }
        let sz = format!("{:011o}\0", data.len());
        let fields: [(usize, &[u8]); 8] = [
            (100, b"0000644\0"),
            (108, b"0000000\0"),
            (116, b"0000000\0"),
            (124, sz.as_bytes()),
            (136, b"00000000000\0"),
            (148, b"        "),
            (156, b"0"),
            (257, b"ustar\000"),
        ];
        fields.into_iter().for_each(|(o, b)| hdr[o..o + b.len()].copy_from_slice(b));
        let sum: u32 = hdr.iter().map(|&b| b as u32).sum();
        hdr[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&hdr);
        tar.extend_from_slice(data);
        tar.resize(tar.len() + (512 - (data.len() % 512)) % 512, 0);
    }
    tar.resize(tar.len() + 1024, 0);
    zstd::bulk::compress(&tar, 3).map_err(|e| Error::Failed(format!("compress python bundle: {e}")))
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
