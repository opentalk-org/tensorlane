//! `.lane` check, plan, and run helpers for `Runtime` (`fg_lane` -> coordinator RPCs).

use crate::block;
use crate::errors::{PlanningError, Raise};
use crate::runtime::Runtime;
use arrow_array::cast::AsArray;
use fg_embed::lane::{json_values_to_batch, load_seed_batches, load_tvar_files};
use fg_embed::unexpected;
use fg_lane::{CheckReport, Lowered, Resolved};
use fg_logic::ir::{Name, Node, Target};
use fg_model::ids::Key;
use fg_model::rpc::{JobMeta, RunOptions, Submit, TableOptions};
use fg_model::wire::{Reply, Rpc};
use pyo3::prelude::*;
use serde_json::json;
use std::path::{Path, PathBuf};

pub(crate) struct RunLaneArgs {
    pub(crate) target: Option<String>,
    pub(crate) limit: Option<u64>,
    pub(crate) follow: bool,
    pub(crate) keep: Vec<String>,
    pub(crate) refresh: Vec<String>,
    pub(crate) tag: Option<String>,
    pub(crate) scratch: bool,
    pub(crate) replace: Vec<String>,
    pub(crate) var_files: Vec<String>,
}

fn resolve_input(path_or_src: &str) -> Result<Resolved, String> {
    let p = Path::new(path_or_src);
    if !path_or_src.contains('\n') && p.is_file() {
        fg_lane::load_project(p).map_err(|e| e.to_string())
    } else {
        let file = fg_lane::parse(path_or_src).map_err(|e| e.to_string())?;
        fg_lane::resolve_file(file).map_err(|e| e.to_string())
    }
}

fn check_and_lower(
    path_or_src: &str,
    strict: bool,
    var_files: &[PathBuf],
) -> PyResult<(Resolved, CheckReport, Lowered)> {
    let mut resolved = resolve_input(path_or_src).map_err(PlanningError::new_err)?;
    let extra = load_tvar_files(var_files).map_err(|e| PlanningError::new_err(e.to_string()))?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, strict).map_err(|diags| {
        let msg = diags.into_iter().map(|d| d.message).collect::<Vec<_>>().join("; ");
        PlanningError::new_err(msg)
    })?;
    let lowered = fg_lane::lower_with_vars(&resolved, &report, &extra);
    Ok((resolved, report, lowered))
}

fn to_py_dict<'py>(py: Python<'py>, value: &serde_json::Value) -> PyResult<Bound<'py, PyAny>> {
    let text = serde_json::to_string(value).map_err(|e| PlanningError::new_err(e.to_string()))?;
    py.import("json")?.call_method1("loads", (text,))
}

pub(crate) fn check_lane<'py>(
    py: Python<'py>,
    path_or_src: &str,
    strict: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let resolved = match resolve_input(path_or_src) {
        Ok(r) => r,
        Err(msg) => {
            let out = json!({
                "ok": false,
                "tables": [],
                "views": [],
                "ops": [],
                "values": [],
                "actors": [],
                "diagnostics": [{"start": 0, "end": 0, "message": msg}],
            });
            return to_py_dict(py, &out);
        }
    };
    let out = match fg_lane::check(&resolved, strict) {
        Ok(report) => json!({
            "ok": true,
            "tables": report.tables.keys().collect::<Vec<_>>(),
            "views": report.views.iter().collect::<Vec<_>>(),
            "ops": report.ops.keys().collect::<Vec<_>>(),
            "values": report.values.iter().collect::<Vec<_>>(),
            "actors": report.actors.iter().collect::<Vec<_>>(),
            "diagnostics": [],
        }),
        Err(diags) => json!({
            "ok": false,
            "tables": [],
            "views": [],
            "ops": [],
            "values": [],
            "actors": [],
            "diagnostics": diags.iter().map(|d| json!({
                "start": d.span.start,
                "end": d.span.end,
                "message": d.message,
            })).collect::<Vec<_>>(),
        }),
    };
    to_py_dict(py, &out)
}

pub(crate) fn plan_lane<'py>(
    py: Python<'py>,
    rt: &Runtime,
    path_or_src: &str,
    target: Option<&str>,
) -> PyResult<Bound<'py, PyAny>> {
    let (_, _, lowered) = check_and_lower(path_or_src, false, &[])?;
    let stored_ops = fetch_stored_ops(py, rt);
    let stored_recipes = fetch_stored_recipes(py, rt);
    let report = fg_lane::plan_diff(&lowered, target, &stored_ops, &stored_recipes);
    let val = serde_json::to_value(&report).map_err(|e| PlanningError::new_err(e.to_string()))?;
    to_py_dict(py, &val)
}

pub(crate) fn run_lane(
    py: Python<'_>,
    rt: &Runtime,
    path_or_src: &str,
    args: RunLaneArgs,
) -> PyResult<String> {
    let var_paths: Vec<PathBuf> = args.var_files.iter().map(PathBuf::from).collect();
    let (_, report, mut lowered) = check_and_lower(path_or_src, false, &var_paths)?;

    for tbl in &lowered.tables {
        if lowered.seeds.contains_key(&tbl.name) {
            continue;
        }
        let mut opts = tbl.options.clone();
        if args.replace.iter().any(|r| r == &tbl.name) {
            opts.create_only = false;
        }
        if !tbl.literal_rows.is_empty() {
            let batch =
                json_values_to_batch(&tbl.literal_rows).map_err(|e| PlanningError::new_err(e.to_string()))?;
            let res = rt.done_blobs(
                py,
                Rpc::Define { table: tbl.name.clone(), options: opts.clone() },
                &[],
                vec![batch],
            );
            if let Err(e) = res
                && !(opts.create_only && e.to_string().contains("already exists"))
            {
                return Err(e);
            }
        } else {
            let _ = rt.done(py, Rpc::Declare { table: tbl.name.clone(), options: opts }, vec![]);
        }
    }

    for (table_name, seed) in &lowered.seeds {
        let mut opts = lowered
            .tables
            .iter()
            .find(|t| &t.name == table_name)
            .map(|t| t.options.clone())
            .unwrap_or_default();
        opts.create_only = false;
        let batches = load_seed_batches(seed).map_err(|e| PlanningError::new_err(e.to_string()))?;
        if batches.is_empty() {
            let _ = rt.done(py, Rpc::Declare { table: table_name.clone(), options: opts }, vec![]);
        } else {
            rt.done_blobs(py, Rpc::Define { table: table_name.clone(), options: opts }, &[], batches)?;
        }
    }

    let ir_bytes = lowered.graph.encode();
    for (name, node) in &lowered.graph.nodes {
        match (name, node) {
            (Name::Writer { table, source }, Node::Writer { column, .. }) => {
                rt.done(
                    py,
                    Rpc::DefineWriter {
                        table: table.clone(),
                        source: source.clone(),
                        column: column.clone(),
                        options: TableOptions::default(),
                        ir: ir_bytes.clone(),
                    },
                    vec![],
                )?;
            }
            (Name::View(v), Node::View { sql, params })
                if !v.starts_with('_') && !lowered.graph.targets.contains(&Target::Table(v.clone())) =>
            {
                let _ = rt.done(
                    py,
                    Rpc::DefineView {
                        name: v.clone(),
                        sql: sql.clone(),
                        params: params.clone(),
                        ir: Some(ir_bytes.clone()),
                    },
                    vec![],
                );
            }
            _ => {}
        }
    }

    let mut options = RunOptions {
        follow: args.follow,
        refresh: args.refresh,
        slices: vec![],
        keep: args.keep,
        limit: args.limit,
        name: args.scratch.then(|| "scratch".into()),
        tag: if args.scratch { None } else { args.tag },
    };

    if let Some(ref t) = args.target {
        if let Some(spec) = lowered.runs.get(t) {
            lowered.graph.targets = spec.targets.clone();
            if options.limit.is_none() {
                options.limit = spec.options.limit;
            }
            if options.tag.is_none() && !args.scratch {
                options.tag = spec.options.tag.clone();
            }
            if !options.follow {
                options.follow = spec.options.follow;
            }
        } else if let Some((tbl, col)) = t.split_once('.') {
            lowered.graph.targets = [Target::Column { table: tbl.into(), column: col.into() }].into();
        } else if lowered.graph.nodes.contains_key(&Name::Value(t.clone())) {
            lowered.graph.targets = [Target::Value(t.clone())].into();
        } else {
            lowered.graph.targets = [Target::Table(t.clone())].into();
        }
    }

    let targets = lowered.graph.targets.iter().map(|t| format!("{t:?}")).collect();
    let ops = report
        .ops
        .values()
        .map(|o| fg_model::fleet::Op {
            op_key: o.op_key,
            name: o.local_name.clone(),
            code_hash: o.op_key.to_string(),
            packages: Some("[]".into()),
            reaches: Some("[]".into()),
            init: None,
            args: None,
            defined_in_job: None,
            doc: None,
            returns: None,
            defined: fg_model::record::Time(0),
        })
        .collect();
    let meta = JobMeta { targets, ops, ..JobMeta::default() };
    let submit = Submit { ir: lowered.graph.encode(), options, workers: lowered.workers, meta };
    match block(py, rt.client().rpc_blobs(Rpc::Run(Box::new(submit)), &[], vec![])).py()?.0 {
        Reply::Job(job) => Ok(job.to_string()),
        other => Err(unexpected(&other)).py(),
    }
}

fn fetch_stored_ops(py: Python<'_>, rt: &Runtime) -> Vec<(String, Key)> {
    let q = "SELECT name, op_key FROM fg.ops WHERE current".to_string();
    let Ok(batches) = rt.rows(py, Rpc::Sql { query: q, params: "null".into(), ir: None }) else {
        return vec![];
    };
    let mut out = vec![];
    for b in batches {
        let Some(names) = b.column(0).as_string_opt::<i32>() else { continue };
        let Some(keys) = b.column(1).as_string_opt::<i32>() else { continue };
        for i in 0..b.num_rows() {
            if let (Some(n), Some(k)) = (names.value(i).into(), keys.value(i).parse::<Key>().ok()) {
                out.push((n.to_string(), k));
            }
        }
    }
    out
}

fn fetch_stored_recipes(py: Python<'_>, rt: &Runtime) -> Vec<(String, String, Key)> {
    let q = "SELECT table_name, \"column\", op_key FROM fg.recipes WHERE current".to_string();
    let Ok(batches) = rt.rows(py, Rpc::Sql { query: q, params: "null".into(), ir: None }) else {
        return vec![];
    };
    let mut out = vec![];
    for b in batches {
        let Some(tbls) = b.column(0).as_string_opt::<i32>() else { continue };
        let Some(cols) = b.column(1).as_string_opt::<i32>() else { continue };
        let Some(keys) = b.column(2).as_string_opt::<i32>() else { continue };
        for i in 0..b.num_rows() {
            if let Ok(k) = keys.value(i).parse::<Key>() {
                out.push((tbls.value(i).to_string(), cols.value(i).to_string(), k));
            }
        }
    }
    out
}
