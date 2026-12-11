//! `.lane` CLI subcommands and interactive debugging / table-mutation primitives:
//! `check`, `plan`, `run`, `preview`, `trace`, `tag`, `append`, `upsert`, and `delete`.
use crate::lane_run::*;
use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_embed::lane::{self, LaneRunOpts, PlanEntry, PlanStatus};
use fg_model::{Error, Result, ids::JobId};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
pub(crate) fn inv(m: impl Into<String>) -> Error {
    Error::Invalid(m.into())
}
pub(crate) fn fail(m: impl std::fmt::Display) -> Error {
    Error::Failed(m.to_string())
}

/// Add `.lane` and table-editing subcommands to `root`.
pub(crate) fn commands(root: Command, located: impl Fn(Command) -> Command) -> Command {
    let f = |id, l, h| Arg::new(id).long(l).action(ArgAction::SetTrue).help(h);
    let ls = |id, l, h| Arg::new(id).long(l).action(ArgAction::Append).help(h);
    let (req, cmd) = (|id| Arg::new(id).required(true), |n, a| Command::new(n).about(a));
    let vf = || ls("var_file", "var-file", "Override variables/seeds from a .tvar file");
    let ns = || f("no_strict", "no-strict", "Disable strict type and SQL hygiene checks");
    let sp = |n| req("spec").value_name(n);
    let jc =
        |n, a| located(cmd(n, a).args([req("table"), req("json_input").value_name("json_file_or_inline")]));
    root.mut_subcommand("status", |s| s.arg(vf()))
        .mut_subcommand("table", |t| {
            t.subcommands([
                jc("append", "Append JSON rows to a table"),
                jc("upsert", "Upsert JSON rows into a table"),
                located(cmd("delete", "Delete rows from a table by --id or --where predicate").args([
                    req("table"),
                    ls("id", "id", "Row _id(s) to delete"),
                    Arg::new("where").long("where").help("SQL WHERE predicate for rows to delete"),
                ])),
                located(
                    cmd("trace", "Trace a row's provenance, errors, and logs")
                        .args([req("table"), req("id").long("id")]),
                ),
            ])
        })
        .mut_subcommand("job", |j| {
            j.subcommand(located(cmd("tag", "Pin and tag a job version").args([req("job"), req("name")])))
        })
        .subcommands([
            located(cmd("check", "Statically check a .tlane/.trun project").args([
                req("file").value_name("file.tlane|file.trun"),
                ns(),
                f("fix", "fix", "Format .tlane/.trun files in place before checking"),
                f("no_invalidate", "no-invalidate", "Fail if any op key differs from stored catalog"),
                f("envs", "envs", "Resolve and print each worker environment and its ops"),
                vf(),
            ])),
            cmd("fmt", "Format .tlane/.trun files and embedded SQL blocks").args([
                req("paths").value_name("file_or_dir").num_args(1..),
                f("check", "check", "Check if files are formatted without modifying them"),
            ]),
            located(cmd("plan", "Show cache-hit, stale, and new steps for a .tlane/.trun target").args([
                sp("file.trun[::target]"),
                f("all", "all", "Include internal plumbing nodes"),
                vf(),
            ])),
            located(
                cmd("explain", "Explain why a .tlane/.trun target is stale or will recompute")
                    .args([sp("file.trun::target"), vf()]),
            ),
            located(cmd("run", "Execute a .tlane/.trun file or target").args([
                sp("file.trun[::target]"),
                Arg::new("limit").long("limit").value_parser(clap::value_parser!(u64)),
                f("follow", "follow", "Keep running in streaming follow mode"),
                ls("keep", "keep", "Keep existing cached values for listed tables/columns"),
                ls("refresh", "refresh", "Force recompute for listed tables/columns"),
                Arg::new("tag").long("tag").help("Tag the resulting job version"),
                Arg::new("description").long("description").help("Self-contained description of this run"),
                f("scratch", "scratch", "Run in an isolated temporary store"),
                ls("replace", "replace", "Replace target table rows"),
                vf(),
            ])),
            located(cmd("pin", "Pin a run snapshot so garbage collection retains it").arg(req("run_id"))),
            located(cmd("unpin", "Unpin a previously pinned run snapshot").arg(req("run_id"))),
            cmd("lsp", "Start .tlane Language Server over stdio").hide(true).arg(ns()),
            cmd("codegen", "Generate a Python types file from .tlane type declarations").args([
                Arg::new("file").required_unless_present("all"),
                Arg::new("out").long("out").required_unless_present("all"),
                Arg::new("style")
                    .long("style")
                    .default_value("dataclass")
                    .value_parser(["dataclass", "typeddict"]),
                f("all", "all", "Run all [[codegen]] entries configured in fg.toml"),
            ]),
            cmd("export", "Export a self-contained .tlane/.trun project bundle with a pruned fg.toml").args(
                [
                    req("file"),
                    req("out").long("out"),
                    f(
                        "allow_local",
                        "allow-local",
                        "Allow exporting while fg.local.toml overrides are active",
                    ),
                ],
            ),
        ])
}
/// Dispatch one of the `.tlane` / edit subcommands; returns `Ok(None)` if `m` is another command.
pub(crate) async fn dispatch(m: &ArgMatches) -> Result<Option<i32>> {
    let code = match m.subcommand() {
        Some(("sql", sub)) if sub.get_one::<String>("sql").is_some() => cmd_scoped_sql(sub).await?,
        Some(("store", s)) if matches!(s.subcommand(), Some(("gc", _))) => {
            let Some(code) = cmd_store_gc(s.subcommand().unwrap().1).await? else { return Ok(None) };
            code
        }
        Some(("pin", sub)) => cmd_pin(sub, true).await?,
        Some(("unpin", sub)) => cmd_pin(sub, false).await?,
        Some(("check", sub)) => cmd_check(sub).await?,
        Some(("fmt", sub)) => cmd_fmt(sub)?,
        Some(("status", sub)) if is_lane_status(sub) => cmd_status(sub).await?,
        Some(("plan", sub)) => cmd_plan(sub).await?,
        Some(("explain", sub)) => cmd_explain(sub).await?,
        Some(("run", sub)) => cmd_run(sub).await?,
        Some(("job", j)) if matches!(j.subcommand(), Some(("tag", _))) => {
            let sub = j.subcommand().unwrap().1;
            let (job, name): (JobId, _) = (req_str(sub, "job").parse()?, req_str(sub, "name"));
            crate::connect(sub, false).await?.tag(job, name).await?;
            let j = json!({ "job": job.to_string(), "tag": name });
            print_json_or(sub, j, || format!("tagged {job} as {name}"))?
        }
        Some(("table", t)) => match t.subcommand() {
            Some(("trace", sub)) => {
                let c = crate::connect_readonly(sub, false).await?;
                let v = lane::trace_row(&c, req_str(sub, "table"), req_str(sub, "id")).await?;
                println!("{}", serde_json::to_string_pretty(&v).map_err(fail)?);
                0
            }
            Some(("append", sub)) => cmd_write(sub, false).await?,
            Some(("upsert", sub)) => cmd_write(sub, true).await?,
            Some(("delete", sub)) => cmd_delete(sub).await?,
            _ => return Ok(None),
        },
        Some(("lsp", sub)) => {
            let (st, rt, mut c) =
                (!sub.get_flag("no_strict"), tokio::runtime::Handle::current(), HashMap::new());
            let h = |m: &str, p: &Value| {
                matches!(m, "fg/plan" | "fg/status" | "fg/sql")
                    .then(|| rt.block_on(handle_lsp_custom(m, p, &mut c)).map_err(|e| e.to_string()))
            };
            tokio::task::block_in_place(|| fg_lane::lsp::serve_stdio_with_handler(st, h)).map_err(fail)?;
            0
        }
        Some(("codegen", sub)) => cmd_codegen(sub)?,
        Some(("export", sub)) => crate::export::cmd_export(sub)?,
        _ => return Ok(None),
    };
    Ok(Some(code))
}
fn cmd_codegen(m: &ArgMatches) -> Result<i32> {
    let run_one = |f: &Path, o: &Path, s: &str| -> Result<()> {
        let rep =
            fg_lane::generate_python_file(f, o, fg_lane::CodegenStyle::parse(s).map_err(Error::Invalid)?)
                .map_err(fail)?;
        println!("generated {} types -> {}", rep.type_count, rep.out_file.display());
        Ok(())
    };
    if !m.get_flag("all") {
        run_one(Path::new(req_str(m, "file")), Path::new(req_str(m, "out")), req_str(m, "style"))?;
        return Ok(0);
    }
    let man = fg_lane::FgManifest::load(&std::env::current_dir().map_err(|e| fail(format!("cwd: {e}")))?);
    let base =
        man.root.as_deref().ok_or_else(|| inv("fg.toml not found in current or parent directories"))?;
    if man.codegen.is_empty() {
        return Err(inv(format!("no [[codegen]] entries found in {}/fg.toml", base.display())));
    }
    for e in &man.codegen {
        if e.file.is_empty() || e.out.is_empty() {
            return Err(inv("[[codegen]] entry in fg.toml missing 'file' or 'out'"));
        }
        run_one(&base.join(&e.file), &base.join(&e.out), &e.style)?;
    }
    Ok(0)
}
async fn cmd_check(m: &ArgMatches) -> Result<i32> {
    let (file, as_json) = (Path::new(req_str(m, "file")), m.get_flag("json"));
    if m.get_flag("fix") {
        let fs = fg_lane::load_project(file).map(|r| r.files).unwrap_or_else(|_| vec![file.to_path_buf()]);
        let n = format_paths(&fs, false)?;
        if n > 0 && !as_json {
            println!("formatted {n} file(s)");
        }
    }
    let (strict, vf) = (!m.get_flag("no_strict"), collect_paths(m, "var_file"));
    let report = lane::check_file_with_vars(file, strict, &vf)?;
    let mut wj = Vec::with_capacity(report.warnings.len());
    for w in &report.warnings {
        if !as_json {
            eprintln!("warning: {}:{}: {}", w.span.line, w.span.col, w.message);
        }
        wj.push(json!({"line": w.span.line, "col": w.span.col, "message": w.message}));
    }
    let (ops, tables, values, views, actors) =
        (report.ops.len(), report.tables.len(), report.values.len(), report.views.len(), report.actors.len());
    let mut out = json!({ "ok": true, "ops": ops, "tables": tables, "values": values, "views": views, "actors": actors, "warnings": wj });
    if m.get_flag("no_invalidate") {
        let (conn, proj, _) = connect_for_lane_meta(m, file, &vf, true).await?;
        let (_, low) = lane::lower_file_with_project(file, strict, &vf, Some(&proj))?;
        let plan = lane::plan_lowered(&conn, &low, file.parent(), None).await?;
        let is_st = |e: &&PlanEntry| matches!(e.status, PlanStatus::StaleOp | PlanStatus::StaleRecipe);
        let stale: Vec<_> = plan.entries.iter().filter(is_st).collect();
        if !stale.is_empty() {
            if as_json {
                let sj = |e: &&PlanEntry| json!({"node": e.node, "op": e.op_name, "status": if e.status == PlanStatus::StaleOp { "stale_op" } else { "stale_recipe" }});
                (out["ok"], out["invalidated"]) =
                    (json!(false), json!(stale.iter().map(sj).collect::<Vec<_>>()));
                println!("{out}");
            } else {
                for e in &stale {
                    let k = if e.status == PlanStatus::StaleOp { "stale(op)" } else { "stale(recipe)" };
                    let suf = e.op_name.as_deref().map_or_else(String::new, |op| format!(" (op: {op})"));
                    eprintln!("invalidated: {} [{k}]{suf}", e.node);
                }
            }
            return Ok(1);
        }
    }
    let mut envs = None;
    if m.get_flag("envs") {
        let (_, low) = lane::lower_file_with_vars(file, strict, &vf)?;
        let (reach, mut rep) = (lane::reachable_ops_for_lowered(&low), report.clone());
        if !reach.is_empty() {
            rep.ops.retain(|n, i| reach.contains(n) || reach.contains(&i.local_name));
        }
        let base = file.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        envs = Some(fg_embed::py_deps::inspect_job_envs(base, &rep, &low.workers)?);
    }
    if as_json {
        if let Some(es) = &envs {
            out["envs_count"] = json!(es.len());
            out["envs"] = json!(es.iter().map(|e| json!({"key": e.key, "source": e.source, "requires_python": e.requires_python, "dep_count": e.dep_count, "ops": e.ops})).collect::<Vec<_>>());
        }
        println!("{out}");
    } else {
        let ext = envs.as_ref().map_or_else(String::new, |es| format!(", {} envs", es.len()));
        println!("ok: {ops} ops, {tables} tables, {values} values, {views} views, {actors} actors{ext}");
        for e in envs.iter().flatten() {
            let py = e.requires_python.as_deref().unwrap_or("default");
            let (k, s, d, n, j) = (&e.key, &e.source, e.dep_count, e.ops.len(), e.ops.join(", "));
            println!("  env {k} ({s}, py {py}, {d} deps, {n} ops): {j}");
        }
    }
    Ok(0)
}
fn cmd_fmt(m: &ArgMatches) -> Result<i32> {
    let (check, mut files) = (m.get_flag("check"), Vec::new());
    for p in m.get_many::<String>("paths").expect("required") {
        collect_lane_files(Path::new(p), &mut files)?;
    }
    files.sort();
    files.dedup();
    let n = format_paths(&files, check)?;
    if check {
        return Ok(i32::from(n > 0));
    }
    let (a, b) = (format!("formatted {n} file(s)"), format!("already formatted ({} file(s))", files.len()));
    println!("{}", if n > 0 { a } else { b });
    Ok(0)
}
fn collect_lane_files(path: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if path.is_file() {
        out.push(path.to_path_buf());
        return Ok(());
    }
    if !path.is_dir() {
        return Err(inv(format!("path not found: {}", path.display())));
    }
    let rd = std::fs::read_dir(path).map_err(|e| fail(format!("read_dir {}: {e}", path.display())))?;
    let mut ps: Vec<_> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    ps.sort();
    let skip = |n: &str| n.starts_with('.') || matches!(n, "target" | "node_modules" | "__pycache__");
    for p in ps {
        let ns = p.file_name().map(|n| n.to_string_lossy()).unwrap_or_default();
        if p.is_dir() && !skip(&ns) {
            collect_lane_files(&p, out)?;
        } else if !p.is_dir() && matches!(p.extension().and_then(|e| e.to_str()), Some("tlane" | "trun")) {
            out.push(p);
        }
    }
    Ok(())
}
fn format_paths(files: &[PathBuf], check_only: bool) -> Result<usize> {
    let mut changed = 0usize;
    for p in files {
        let src = std::fs::read_to_string(p).map_err(|e| fail(format!("read {}: {e}", p.display())))?;
        let fmt = fg_lane::fmt::format_source(&src);
        if fmt != src {
            changed += 1;
            if check_only {
                println!("{}", p.display());
            } else {
                std::fs::write(p, &fmt).map_err(|e| fail(format!("write {}: {e}", p.display())))?;
            }
        }
    }
    Ok(changed)
}
async fn cmd_plan(m: &ArgMatches) -> Result<i32> {
    let ((path, tgt), vf) = (lane::split_target_spec(req_str(m, "spec")), collect_paths(m, "var_file"));
    let conn = connect_for_lane_meta(m, &path, &vf, true).await?.0;
    let rep = lane::plan_file_with_vars(&conn, &path, tgt.as_deref(), &vf).await?;
    if m.get_flag("json") {
        println!("{}", serde_json::to_string_pretty(&rep).map_err(fail)?);
        return Ok(0);
    }
    let all = m.get_flag("all");
    let ok = |e: &&PlanEntry| {
        let l = e.node.rsplit('.').next().unwrap_or(&e.node);
        all || (e.op_name.as_deref() != Some("_project")
            && !e.node.contains("<-")
            && !(l.starts_with('_') && l.len() >= 9 && l[1..].bytes().all(|b| b.is_ascii_hexdigit())))
    };
    let vis: Vec<_> = rep.entries.iter().filter(ok).collect();
    let wn = vis.iter().map(|e| e.node.len()).max().unwrap_or(4).max(4);
    let wo = vis.iter().map(|e| e.op_name.as_deref().unwrap_or("-").len()).max().unwrap_or(2).max(2);
    println!("{:<wn$}  {:<wo$}  STATUS", "NODE", "OP");
    let mut c = [0usize; 3];
    for e in &vis {
        let (st, i) = [("cached", 0), ("stale(op)", 1), ("stale(recipe)", 1), ("new", 2)][e.status as usize];
        c[i] += 1;
        println!("{:<wn$}  {:<wo$}  {st}", e.node, e.op_name.as_deref().unwrap_or("-"));
    }
    let h = rep.entries.len().saturating_sub(vis.len());
    let ext = if h > 0 { format!(" ({h} internal nodes hidden; use --all to show)") } else { String::new() };
    println!("summary: {} cached, {} stale, {} new{ext}", c[0], c[1], c[2]);
    Ok(0)
}
pub(crate) fn manifest_for(path: &Path) -> fg_lane::FgManifest {
    let par = |p: &Path| p.parent().filter(|d| !d.as_os_str().is_empty()).map(Path::to_path_buf);
    let dir = std::fs::canonicalize(path).ok().and_then(|p| par(&p)).or_else(|| par(path));
    fg_lane::FgManifest::load(&dir.or_else(|| std::env::current_dir().ok()).unwrap_or_else(|| ".".into()))
}
fn check_prod_lockout(path: &Path, opts: &LaneRunOpts) -> Result<()> {
    let msg = "refusing tagged/prod run while fg.local.toml overrides are active (remove fg.local.toml or run with --scratch)";
    if !opts.scratch && opts.tag.is_some() && manifest_for(path).has_local_overrides() {
        return Err(inv(msg));
    }
    Ok(())
}
async fn cmd_run(m: &ArgMatches) -> Result<i32> {
    let (path, target) = lane::split_target_spec(req_str(m, "spec"));
    let mut opts = parse_run_opts(m, target);
    opts.project = opts.project.or(resolve_profile(m, &path)?.and_then(|p| p.project));
    check_prod_lockout(&path, &opts)?;
    let job = if opts.scratch {
        lane::run_scratch(&path, opts).await?
    } else {
        let conn = connect_for_lane_meta(m, &path, &opts.var_files, false).await?.0;
        let job = lane::run_file(&conn, &path, opts).await?;
        let state = conn.wait(&job).await?;
        if state != fg_model::record::JobState::Succeeded {
            return Err(fail(format!("job {job} finished with status {state:?}")));
        }
        job
    };
    print_json_or(m, json!({ "job": job.to_string() }), || format!("{job}"))
}
pub(crate) fn parse_run_opts(m: &ArgMatches, target: Option<String>) -> LaneRunOpts {
    let (g, f, s) = (|k| m.get_one::<String>(k).cloned(), |k| m.get_flag(k), |k| collect_strings(m, k));
    let (project, limit, follow, tag, description, scratch) =
        (g("project"), m.get_one("limit").copied(), f("follow"), g("tag"), g("description"), f("scratch"));
    let (keep, refresh, replace, var_files) =
        (s("keep"), s("refresh"), s("replace"), collect_paths(m, "var_file"));
    LaneRunOpts {
        project,
        target,
        limit,
        follow,
        keep,
        refresh,
        tag,
        description,
        scratch,
        replace,
        var_files,
    }
}
pub(crate) fn req_str<'a>(m: &'a ArgMatches, id: &str) -> &'a str {
    m.get_one::<String>(id).expect("required")
}
pub(crate) fn collect_strings(m: &ArgMatches, id: &str) -> Vec<String> {
    m.get_many::<String>(id).map(|vs| vs.cloned().collect()).unwrap_or_default()
}
pub(crate) fn collect_paths(m: &ArgMatches, id: &str) -> Vec<PathBuf> {
    m.get_many::<String>(id).map(|vs| vs.map(PathBuf::from).collect()).unwrap_or_default()
}
pub(crate) fn store_or_default(st: Option<String>, proj: &str) -> String {
    let env = || std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty());
    st.or_else(env).unwrap_or_else(|| crate::home().join(".fieldgraph").join(proj).display().to_string())
}
pub(crate) fn print_json_or(m: &ArgMatches, j: Value, text: impl FnOnce() -> String) -> Result<i32> {
    println!("{}", if m.get_flag("json") { j.to_string() } else { text() });
    Ok(0)
}
pub(crate) fn print_report(
    m: &ArgMatches,
    rep: &impl serde::Serialize,
    fmt: impl FnOnce() -> String,
) -> Result<i32> {
    println!("{}", if m.get_flag("json") { serde_json::to_string_pretty(rep).map_err(fail)? } else { fmt() });
    Ok(0)
}
#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
