//! `.lane` check, plan, and run PyO3 adapters (delegating execution to `fg_embed::lane`).

use crate::block;
use crate::errors::{PlanningError, Raise};
use crate::runtime::Runtime;
use fg_embed::lane::{
    LaneRunOpts, TableSeed, load_tvar_files, plan_lowered_on_branch, run_lowered, run_lowered_scratch,
};
use fg_lane::{CheckReport, Lowered, Resolved};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::json;
use std::path::{Path, PathBuf};

pub(crate) struct RunLaneArgs {
    pub(crate) target: Option<String>,
    pub(crate) limit: Option<u64>,
    pub(crate) follow: bool,
    pub(crate) keep: Vec<String>,
    pub(crate) refresh: Vec<String>,
    pub(crate) tag: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) branch: Option<String>,
    pub(crate) scratch: bool,
    pub(crate) replace: Vec<String>,
    pub(crate) var_files: Vec<String>,
}

fn resolve_input(path_or_src: &str) -> Result<(Resolved, Option<PathBuf>), String> {
    let p = Path::new(path_or_src);
    if !path_or_src.contains('\n') && p.is_file() {
        let r = fg_lane::load_project(p).map_err(|e| e.to_string())?;
        Ok((r, p.parent().map(Path::to_path_buf)))
    } else {
        let file = fg_lane::parse(path_or_src).map_err(|e| e.to_string())?;
        Ok((fg_lane::resolve_file(file).map_err(|e| e.to_string())?, None))
    }
}

fn check_and_lower(
    path_or_src: &str,
    strict: bool,
    var_files: &[PathBuf],
    project: Option<&str>,
) -> PyResult<(CheckReport, Lowered, Option<PathBuf>)> {
    let (mut resolved, base_dir) = resolve_input(path_or_src).map_err(PlanningError::new_err)?;
    let extra = load_tvar_files(var_files).map_err(|e| PlanningError::new_err(e.to_string()))?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, strict).map_err(|diags| {
        let msg = diags.into_iter().map(|d| d.message).collect::<Vec<_>>().join("; ");
        PlanningError::new_err(msg)
    })?;
    let lowered = fg_lane::lower_with_project(&resolved, &report, &extra, project);
    Ok((report, lowered, base_dir))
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
    let (resolved, _) = match resolve_input(path_or_src) {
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

pub(crate) fn job_summary(py: Python<'_>, rt: &Runtime, id: &str) -> PyResult<()> {
    let mut lines = vec![];
    if let fg_model::wire::Reply::Status { error: Some(e), .. } =
        rt.call(py, fg_model::wire::Rpc::Status { job: crate::errors::job(id)? })?
    {
        lines.push(format!("job {id} failed: {e}"));
    }
    let q = format!(
        "SELECT concat(op, ': ', CAST(count(*) AS VARCHAR), ' rows failed, first: ', min(concat(error_type, ': ', message))) FROM fg.errors WHERE job = '{id}' GROUP BY op ORDER BY op"
    );
    for b in rt.rows(py, fg_model::wire::Rpc::Sql { query: q, params: "null".into(), ir: None })? {
        let text = arrow_array::cast::AsArray::as_string_opt::<i32>(b.column(0));
        lines.extend(text.into_iter().flat_map(|a| a.iter().flatten().map(|l| format!("job {id}: {l}"))));
    }
    let stderr = py.import("sys")?.getattr("stderr")?;
    lines.iter().try_for_each(|l| stderr.call_method1("write", (format!("{l}\n"),)).map(drop))
}

pub(crate) fn frames(rows: arrow_array::RecordBatch) -> Vec<arrow_array::RecordBatch> {
    let (n, k) = (rows.num_rows(), rows.get_array_memory_size().div_ceil(32 << 20));
    if k <= 1 || n <= 1 {
        return vec![rows];
    }
    let per = n.div_ceil(k);
    (0..n).step_by(per).map(|i| rows.slice(i, per.min(n - i))).collect()
}

pub(crate) fn plan_lane<'py>(
    py: Python<'py>,
    rt: &Runtime,
    path_or_src: &str,
    target: Option<&str>,
    branch: Option<&str>,
) -> PyResult<Bound<'py, PyAny>> {
    let (_, lowered, base_dir) = check_and_lower(path_or_src, false, &[], Some(&rt.project))?;
    let report =
        block(py, plan_lowered_on_branch(rt.client(), &lowered, base_dir.as_deref(), target, branch)).py()?;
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
    let (report, lowered, _) = check_and_lower(path_or_src, false, &var_paths, Some(&rt.project))?;
    let opts = LaneRunOpts {
        project: Some(rt.project.clone()),
        target: args.target,
        limit: args.limit,
        follow: args.follow,
        keep: args.keep,
        refresh: args.refresh,
        tag: args.tag,
        description: args.description,
        branch: args.branch,
        scratch: args.scratch,
        replace: args.replace,
        var_files: var_paths,
    };
    let job = if opts.scratch {
        block(py, run_lowered_scratch(Some(&report), &lowered, &opts)).py()?
    } else {
        block(py, run_lowered(rt.client(), Some(&report), &lowered, &opts)).py()?
    };
    Ok(job.to_string())
}

pub(crate) fn resolve_lane<'py>(
    py: Python<'py>,
    rt: &Runtime,
    path_or_src: &str,
    var_files: Vec<String>,
) -> PyResult<(Bound<'py, PyBytes>, Bound<'py, PyAny>)> {
    let var_paths: Vec<PathBuf> = var_files.iter().map(PathBuf::from).collect();
    let (_, mut lowered, _) = check_and_lower(path_or_src, false, &var_paths, Some(&rt.project))?;
    let mut alias_ve = Vec::new();
    for (local, qual) in &lowered.table_names {
        if let Some(mut vt) = lowered.graph.ve_tables.get(qual).cloned() {
            if !matches!(lowered.seeds.get(qual), Some(TableSeed::Store(_))) {
                vt.source_id = qual.clone();
                lowered.graph.ve_tables.insert(qual.clone(), vt.clone());
            }
            if local != qual && !lowered.graph.ve_tables.contains_key(local) {
                alias_ve.push((local.clone(), vt));
            }
        }
    }
    for (local, vt) in alias_ve {
        lowered.graph.ve_tables.insert(local, vt);
    }
    let ir = lowered.graph.encode();
    let mut tables = serde_json::Map::new();
    let root_map: std::collections::BTreeMap<&str, &fg_lane::TableInit> =
        lowered.tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let make_entry = |qual: &str| {
        let root = root_map.get(qual);
        let seed = lowered.seeds.get(qual);
        let source_id = match seed {
            Some(TableSeed::Store(ptr)) => ptr.trim().to_owned(),
            _ => qual.to_owned(),
        };
        let read_only = matches!(seed, Some(TableSeed::Parquet(_) | TableSeed::Jsonl(_)));
        let fields: Vec<&str> =
            root.map_or_else(Vec::new, |t| t.fields.iter().map(|(f, _)| f.as_str()).collect());
        json!({
            "qualified": qual,
            "source_id": source_id,
            "is_root": root.is_some(),
            "read_only": read_only,
            "fields": fields,
        })
    };
    for (local, qual) in &lowered.table_names {
        let val = make_entry(qual);
        tables.insert(local.clone(), val.clone());
        if qual != local {
            tables.insert(qual.clone(), val);
        }
    }
    for t in &lowered.tables {
        if !tables.contains_key(&t.name) {
            tables.insert(t.name.clone(), make_entry(&t.name));
        }
    }
    let meta = json!({ "tables": tables });
    Ok((PyBytes::new(py, &ir), to_py_dict(py, &meta)?))
}
