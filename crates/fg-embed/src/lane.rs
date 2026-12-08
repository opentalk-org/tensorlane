//! Shared `.lane` check, plan, run, preview, trace, and JSON-batch helpers for `fg` CLI and `fg-py`.

use crate::lane_bundle::{
    build_py_bundle_batch_with_extra, prune_graph_to_targets, prune_lowered, prune_report,
};
use crate::lane_seed::seed_tables;
use crate::lane_store::record_ve_run_metadata;
use crate::{Client, Config, Embed, unexpected};
use arrow_array::{Array, RecordBatch, cast::AsArray};
use fg_logic::ir::{GraphSpec, Name, Node, Target};
use fg_model::fleet::Op;
use fg_model::ids::{JobId, Key};
use fg_model::record::Time;
use fg_model::rpc::{JobMeta, Reply, Rpc, RunOptions, Submit};
use fg_model::{Error, Result};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

pub use crate::lane_bundle::{build_py_bundle_batch, bundle_local_py_files, reachable_ops_for_lowered};
pub use crate::lane_seed::{
    batches_to_json, check_overwrite_guards, json_to_batch, json_values_to_batch, load_seed_batches,
    load_tvar_files,
};
pub use crate::lane_store::snapshot_live_run;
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

pub(crate) fn extract_name_keys(batches: &[RecordBatch], out: &mut Vec<(String, Key)>) {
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
    let existing = check_overwrite_guards(client, &pruned_low, &opts.replace, &opts.refresh).await?;
    seed_tables(client, &pruned_low, &opts.replace, &existing).await?;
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

fn escape_sql(s: &str) -> String {
    s.replace('\'', "''")
}

pub(crate) fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
