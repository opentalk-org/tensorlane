//! `.lane` check, plan, and run PyO3 adapters (delegating execution to `fg_embed::lane`).

use crate::block;
use crate::errors::{PlanningError, Raise};
use crate::runtime::Runtime;
use fg_embed::lane::{LaneRunOpts, load_tvar_files, plan_lowered, run_lowered, run_lowered_scratch};
use fg_lane::{CheckReport, Lowered, Resolved};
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

pub(crate) fn plan_lane<'py>(
    py: Python<'py>,
    rt: &Runtime,
    path_or_src: &str,
    target: Option<&str>,
) -> PyResult<Bound<'py, PyAny>> {
    let (_, lowered, base_dir) = check_and_lower(path_or_src, false, &[], Some(&rt.project))?;
    let report = block(py, plan_lowered(rt.client(), &lowered, base_dir.as_deref(), target)).py()?;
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
