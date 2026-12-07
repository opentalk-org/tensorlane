//! `.lane` CLI subcommands and interactive debugging / table-mutation primitives:
//! `check`, `plan`, `run`, `preview`, `trace`, `tag`, `append`, `upsert`, and `delete`.

use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_embed::lane::{self, LaneRunOpts, PlanStatus};
use fg_embed::{Config, Embed, lane_status};
use fg_model::ids::JobId;
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Add `.lane` and table-editing subcommands to `root`.
pub(crate) fn commands(root: Command, located: impl Fn(Command) -> Command) -> Command {
    let flag = |id, l, h| Arg::new(id).long(l).action(ArgAction::SetTrue).help(h);
    let list = |id, l, h| Arg::new(id).long(l).action(ArgAction::Append).help(h);
    let (req, cmd) = (|id| Arg::new(id).required(true), |n, a| Command::new(n).about(a));
    let vf = || list("var_file", "var-file", "Override variables/seeds from a .tvar file");
    let json_cmd =
        |n, a| located(cmd(n, a).args([req("table"), req("json_input").value_name("json_file_or_inline")]));
    let pin_cmd = |n, a| located(cmd(n, a).arg(req("run_id")));
    let no_strict = || flag("no_strict", "no-strict", "Disable strict type and SQL hygiene checks");
    let check = located(cmd("check", "Statically check a .tlane/.trun project").args([
        req("file").value_name("file.tlane|file.trun"),
        no_strict(),
        flag("fix", "fix", "Format .tlane/.trun files in place before checking"),
        flag("no_invalidate", "no-invalidate", "Fail if any op key differs from stored catalog"),
        flag("envs", "envs", "Resolve and print each worker environment and its ops"),
        vf(),
    ]));
    let run = located(cmd("run", "Execute a .tlane/.trun file or target").args([
        req("spec").value_name("file.trun[::target]"),
        Arg::new("limit").long("limit").value_parser(clap::value_parser!(u64)),
        flag("follow", "follow", "Keep running in streaming follow mode"),
        list("keep", "keep", "Keep existing cached values for listed tables/columns"),
        list("refresh", "refresh", "Force recompute for listed tables/columns"),
        Arg::new("tag").long("tag").help("Tag the resulting job version"),
        flag("scratch", "scratch", "Run in an isolated temporary store"),
        list("replace", "replace", "Replace target table rows"),
        vf(),
    ]));
    let codegen = cmd("codegen", "Generate a Python types file from .tlane type declarations").args([
        Arg::new("file").required_unless_present("all"),
        Arg::new("out").long("out").required_unless_present("all"),
        Arg::new("style").long("style").default_value("dataclass").value_parser(["dataclass", "typeddict"]),
        flag("all", "all", "Run all [[codegen]] entries configured in fg.toml"),
    ]);
    let export = cmd("export", "Export a self-contained .tlane/.trun project bundle with a pruned fg.toml")
        .args([
            req("file"),
            req("out").long("out"),
            flag("allow_local", "allow-local", "Allow exporting while fg.local.toml overrides are active"),
        ]);
    root.mut_subcommand("status", |s| s.arg(vf()))
        .mut_subcommand("table", |t| {
            t.subcommands([
                json_cmd("append", "Append JSON rows to a table"),
                json_cmd("upsert", "Upsert JSON rows into a table"),
                located(cmd("delete", "Delete rows from a table by --id or --where predicate").args([
                    req("table"),
                    list("id", "id", "Row _id(s) to delete"),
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
            check,
            cmd("fmt", "Format .tlane/.trun files and embedded SQL blocks").args([
                req("paths").value_name("file_or_dir").num_args(1..),
                flag("check", "check", "Check if files are formatted without modifying them"),
            ]),
            located(cmd("plan", "Show cache-hit, stale, and new steps for a .tlane/.trun target").args([
                req("spec").value_name("file.trun[::target]"),
                flag("all", "all", "Include internal plumbing nodes"),
                vf(),
            ])),
            located(
                cmd("explain", "Explain why a .tlane/.trun target is stale or will recompute")
                    .args([req("spec").value_name("file.trun::target"), vf()]),
            ),
            run,
            pin_cmd("pin", "Pin a run snapshot so garbage collection retains it"),
            pin_cmd("unpin", "Unpin a previously pinned run snapshot"),
            cmd("lsp", "Start .tlane Language Server over stdio").hide(true).arg(no_strict()),
            codegen,
            export,
        ])
}

/// Dispatch one of the `.tlane` / edit subcommands; returns `Ok(None)` if `m` is another command.
pub(crate) async fn dispatch(m: &ArgMatches) -> Result<Option<i32>> {
    match m.subcommand() {
        Some(("sql", sub)) if sub.get_one::<String>("sql").is_some() => Ok(Some(cmd_scoped_sql(sub).await?)),
        Some(("store", s))
            if matches!(s.subcommand(), Some(("gc", sub))
                if sub.get_flag("dry_run") || ["older_than", "budget", "max_bytes"].iter().any(|k| sub.get_one::<String>(k).is_some())) =>
        {
            Ok(Some(cmd_ve_gc(s.subcommand().unwrap().1).await?))
        }
        Some(("pin", sub)) => Ok(Some(cmd_pin(sub, true).await?)),
        Some(("unpin", sub)) => Ok(Some(cmd_pin(sub, false).await?)),
        Some(("check", sub)) => Ok(Some(cmd_check(sub).await?)),
        Some(("fmt", sub)) => Ok(Some(cmd_fmt(sub)?)),
        Some(("status", sub)) if is_lane_status(sub) => Ok(Some(cmd_status(sub).await?)),
        Some(("plan", sub)) => Ok(Some(cmd_plan(sub).await?)),
        Some(("explain", sub)) => Ok(Some(cmd_explain(sub).await?)),
        Some(("run", sub)) => Ok(Some(cmd_run(sub).await?)),
        Some(("job", j)) => match j.subcommand() {
            Some(("tag", sub)) => Ok(Some(cmd_tag(sub).await?)),
            _ => Ok(None),
        },
        Some(("table", t)) => match t.subcommand() {
            Some(("trace", sub)) => Ok(Some(cmd_trace(sub).await?)),
            Some(("append", sub)) => Ok(Some(cmd_write(sub, false).await?)),
            Some(("upsert", sub)) => Ok(Some(cmd_write(sub, true).await?)),
            Some(("delete", sub)) => Ok(Some(cmd_delete(sub).await?)),
            _ => Ok(None),
        },
        Some(("lsp", sub)) => {
            let (strict, rt, mut cache) =
                (!sub.get_flag("no_strict"), tokio::runtime::Handle::current(), HashMap::new());
            tokio::task::block_in_place(|| {
                fg_lane::lsp::serve_stdio_with_handler(strict, |method, params| {
                    matches!(method, "fg/plan" | "fg/status" | "fg/sql")
                        .then(|| rt.block_on(handle_lsp_custom(method, params, &mut cache)))
                })
            })
            .map_err(|e| Error::Failed(e.to_string()))?;
            Ok(Some(0))
        }
        Some(("codegen", sub)) => Ok(Some(cmd_codegen(sub)?)),
        Some(("export", sub)) => Ok(Some(crate::export::cmd_export(sub)?)),
        _ => Ok(None),
    }
}

fn cmd_codegen(m: &ArgMatches) -> Result<i32> {
    let run_one = |file: &Path, out: &Path, style: &str| -> Result<()> {
        let st = fg_lane::CodegenStyle::parse(style).map_err(Error::Invalid)?;
        let rep = fg_lane::generate_python_file(file, out, st).map_err(|e| Error::Failed(e.to_string()))?;
        println!("generated {} types -> {}", rep.type_count, rep.out_file.display());
        Ok(())
    };
    if !m.get_flag("all") {
        run_one(Path::new(req_str(m, "file")), Path::new(req_str(m, "out")), req_str(m, "style"))?;
        return Ok(0);
    }
    let cwd = std::env::current_dir().map_err(|e| Error::Failed(format!("cwd: {e}")))?;
    let manifest = fg_lane::FgManifest::load(&cwd);
    let err = || Error::Invalid("fg.toml not found in current or parent directories".into());
    let base = manifest.root.as_deref().ok_or_else(err)?;
    if manifest.codegen.is_empty() {
        return Err(Error::Invalid(format!("no [[codegen]] entries found in {}/fg.toml", base.display())));
    }
    for e in &manifest.codegen {
        if e.file.is_empty() || e.out.is_empty() {
            return Err(Error::Invalid("[[codegen]] entry in fg.toml missing 'file' or 'out'".into()));
        }
        let abs = |p: &str| if Path::new(p).is_absolute() { PathBuf::from(p) } else { base.join(p) };
        run_one(&abs(&e.file), &abs(&e.out), &e.style)?;
    }
    Ok(0)
}

async fn cmd_check(m: &ArgMatches) -> Result<i32> {
    let (file, as_json) = (Path::new(req_str(m, "file")), m.get_flag("json"));
    if m.get_flag("fix") {
        let targets =
            fg_lane::load_project(file).map(|r| r.files).unwrap_or_else(|_| vec![file.to_path_buf()]);
        let changed = format_paths(&targets, false)?;
        if changed > 0 && !as_json {
            println!("formatted {changed} file(s)");
        }
    }
    let (strict, var_files) = (!m.get_flag("no_strict"), collect_paths(m, "var_file"));
    let report = lane::check_file_with_vars(file, strict, &var_files)?;
    let wj: Vec<_> = report
        .warnings
        .iter()
        .map(|w| json!({ "line": w.span.line, "col": w.span.col, "message": w.message }))
        .collect();
    if !as_json {
        for w in &report.warnings {
            eprintln!("warning: {}:{}: {}", w.span.line, w.span.col, w.message);
        }
    }
    let (ops, tables, values, views, actors) =
        (report.ops.len(), report.tables.len(), report.values.len(), report.views.len(), report.actors.len());
    let summary = |ok: bool| json!({ "ok": ok, "ops": ops, "tables": tables, "values": values, "views": views, "actors": actors, "warnings": wj });
    if m.get_flag("no_invalidate") {
        let (conn, project, _) = connect_for_lane_meta(m, file, &var_files, true).await?;
        let (_, lowered) = lane::lower_file_with_project(file, strict, &var_files, Some(&project))?;
        let plan = lane::plan_lowered(&conn, &lowered, file.parent(), None).await?;
        if plan.stale > 0 {
            let stale: Vec<_> = plan
                .entries
                .iter()
                .filter(|e| matches!(e.status, PlanStatus::StaleOp | PlanStatus::StaleRecipe))
                .collect();
            if as_json {
                let mut out = summary(false);
                out["invalidated"] = json!(stale.iter().map(|e| json!({ "node": e.node, "op": e.op_name, "status": if e.status == PlanStatus::StaleOp { "stale_op" } else { "stale_recipe" } })).collect::<Vec<_>>());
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
    let resolved_envs = if m.get_flag("envs") {
        let (_, lowered) = lane::lower_file_with_vars(file, strict, &var_files)?;
        let reach = lane::reachable_ops_for_lowered(&lowered);
        let mut env_rep = report.clone();
        if !reach.is_empty() {
            env_rep.ops.retain(|n, info| reach.contains(n) || reach.contains(&info.local_name));
        }
        let base = file.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        Some(fg_embed::py_deps::inspect_job_envs(base, &env_rep, &lowered.workers)?)
    } else {
        None
    };
    if as_json {
        let mut out = summary(true);
        if let Some(envs) = &resolved_envs {
            out["envs_count"] = json!(envs.len());
            out["envs"] = json!(envs.iter().map(|e| json!({ "key": e.key, "source": e.source, "requires_python": e.requires_python, "dep_count": e.dep_count, "ops": e.ops })).collect::<Vec<_>>());
        }
        println!("{out}");
    } else {
        let ok = format!("ok: {ops} ops, {tables} tables, {values} values, {views} views, {actors} actors");
        if let Some(envs) = &resolved_envs {
            println!("{ok}, {} envs", envs.len());
            for e in envs {
                let py = e.requires_python.as_deref().unwrap_or("default");
                let (k, s, d, n, j) = (&e.key, &e.source, e.dep_count, e.ops.len(), e.ops.join(", "));
                println!("  env {k} ({s}, py {py}, {d} deps, {n} ops): {j}");
            }
        } else {
            println!("{ok}");
        }
    }
    Ok(0)
}

fn cmd_fmt(m: &ArgMatches) -> Result<i32> {
    let (check_only, mut files) = (m.get_flag("check"), Vec::new());
    for p in m.get_many::<String>("paths").expect("required") {
        collect_lane_files(Path::new(p), &mut files)?;
    }
    files.sort();
    files.dedup();
    let changed = format_paths(&files, check_only)?;
    if check_only {
        return Ok(i32::from(changed > 0));
    }
    let msg = if changed > 0 {
        format!("formatted {changed} file(s)")
    } else {
        format!("already formatted ({} file(s))", files.len())
    };
    println!("{msg}");
    Ok(0)
}
fn collect_lane_files(path: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if path.is_file() {
        return Ok(out.push(path.to_path_buf()));
    }
    if !path.is_dir() {
        return Err(Error::Invalid(format!("path not found: {}", path.display())));
    }
    let mut entries: Vec<_> = std::fs::read_dir(path)
        .map_err(|e| Error::Failed(format!("read_dir {}: {e}", path.display())))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.path());
    for e in entries {
        let (p, n) = (e.path(), e.file_name());
        let ns = n.to_string_lossy();
        if p.is_dir()
            && !ns.starts_with('.')
            && !matches!(ns.as_ref(), "target" | "node_modules" | "__pycache__")
        {
            collect_lane_files(&p, out)?;
        } else if !p.is_dir() && matches!(p.extension().and_then(|e| e.to_str()), Some("tlane" | "trun")) {
            out.push(p);
        }
    }
    Ok(())
}
fn format_paths(files: &[PathBuf], check_only: bool) -> Result<usize> {
    let mut changed = 0usize;
    for path in files {
        let src = std::fs::read_to_string(path)
            .map_err(|e| Error::Failed(format!("read {}: {e}", path.display())))?;
        let fmt = fg_lane::fmt::format_source(&src);
        if fmt != src {
            changed += 1;
            if check_only {
                println!("{}", path.display());
            } else {
                std::fs::write(path, &fmt)
                    .map_err(|e| Error::Failed(format!("write {}: {e}", path.display())))?;
            }
        }
    }
    Ok(changed)
}
async fn cmd_plan(m: &ArgMatches) -> Result<i32> {
    let ((path, tgt), vf) = (lane::split_target_spec(req_str(m, "spec")), collect_paths(m, "var_file"));
    let conn = connect_for_lane_meta(m, &path, &vf, true).await?.0;
    let report = lane::plan_file_with_vars(&conn, &path, tgt.as_deref(), &vf).await?;
    if m.get_flag("json") {
        return print_pretty_json(&report);
    }
    let show_all = m.get_flag("all");
    let vis: Vec<_> = report.entries.iter().filter(|e| show_all || !is_internal_plan_node(e)).collect();
    let hidden = report.entries.len().saturating_sub(vis.len());
    let wn = vis.iter().map(|e| e.node.len()).max().unwrap_or(4).max(4);
    let wo = vis.iter().map(|e| e.op_name.as_deref().unwrap_or("-").len()).max().unwrap_or(2).max(2);
    println!("{:<wn$}  {:<wo$}  STATUS", "NODE", "OP");
    let mut c = [0usize; 3];
    for e in &vis {
        let (st, i) = match e.status {
            PlanStatus::Cached => ("cached", 0),
            PlanStatus::StaleOp => ("stale(op)", 1),
            PlanStatus::StaleRecipe => ("stale(recipe)", 1),
            PlanStatus::New => ("new", 2),
        };
        c[i] += 1;
        println!("{:<wn$}  {:<wo$}  {st}", e.node, e.op_name.as_deref().unwrap_or("-"));
    }
    let ext = if hidden > 0 {
        format!(" ({hidden} internal nodes hidden; use --all to show)")
    } else {
        String::new()
    };
    println!("summary: {} cached, {} stale, {} new{ext}", c[0], c[1], c[2]);
    Ok(0)
}
fn is_internal_plan_node(e: &fg_embed::lane::PlanEntry) -> bool {
    let leaf = e.node.rsplit('.').next().unwrap_or(&e.node);
    e.op_name.as_deref() == Some("_project")
        || e.node.contains("<-")
        || (leaf.starts_with('_') && leaf.len() >= 9 && leaf[1..].bytes().all(|b| b.is_ascii_hexdigit()))
}
fn manifest_for(path: &Path) -> fg_lane::FgManifest {
    let base = std::fs::canonicalize(path)
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .or_else(|| path.parent().filter(|p| !p.as_os_str().is_empty()).map(Path::to_path_buf))
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    fg_lane::FgManifest::load(&base)
}
fn check_prod_lockout(path: &Path, opts: &LaneRunOpts) -> Result<()> {
    if !opts.scratch && opts.tag.is_some() && manifest_for(path).has_local_overrides() {
        return Err(Error::Invalid(
            "refusing tagged/prod run while fg.local.toml overrides are active (remove fg.local.toml or run with --scratch)".into(),
        ));
    }
    Ok(())
}
async fn cmd_run(m: &ArgMatches) -> Result<i32> {
    let (path, target) = lane::split_target_spec(req_str(m, "spec"));
    let mut opts = parse_run_opts(m, target);
    if opts.project.is_none() {
        opts.project = resolve_profile(m, &path)?.and_then(|p| p.project);
    }
    check_prod_lockout(&path, &opts)?;
    let job = if opts.scratch {
        lane::run_scratch(&path, opts).await?
    } else {
        let conn = connect_for_lane_meta(m, &path, &opts.var_files, false).await?.0;
        let job = lane::run_file(&conn, &path, opts).await?;
        let state = conn.wait(&job).await?;
        if state != fg_model::record::JobState::Succeeded {
            return Err(Error::Failed(format!("job {job} finished with status {state:?}")));
        }
        job
    };
    print_json_or(m, json!({ "job": job.to_string() }), || format!("{job}"))
}
async fn cmd_trace(m: &ArgMatches) -> Result<i32> {
    let c = crate::connect_readonly(m, false).await?;
    print_pretty_json(&lane::trace_row(&c, req_str(m, "table"), req_str(m, "id")).await?)
}
async fn cmd_tag(m: &ArgMatches) -> Result<i32> {
    let (job, name): (JobId, _) = (req_str(m, "job").parse()?, req_str(m, "name"));
    crate::connect(m, false).await?.tag(job, name).await?;
    print_json_or(m, json!({ "job": job.to_string(), "tag": name }), || format!("tagged {job} as {name}"))
}
async fn cmd_write(m: &ArgMatches, upsert: bool) -> Result<i32> {
    let verb = if upsert { "upsert" } else { "append" };
    let table = resolve_mutable_table_target(req_str(m, "table"), verb)?;
    let inp = req_str(m, "json_input");
    let text = if Path::new(inp).is_file() {
        std::fs::read_to_string(inp).map_err(|e| Error::Invalid(format!("read {inp}: {e}")))?
    } else {
        inp.to_owned()
    };
    let batch = lane::json_to_batch(&text)?;
    let rows = batch.num_rows();
    let rpc =
        if upsert { Rpc::Upsert { table: table.clone() } } else { Rpc::Append { table: table.clone() } };
    crate::connect(m, false).await?.rpc(rpc, vec![batch]).await?;
    print_json_or(m, json!({ "rows": rows }), || format!("{verb}ed {rows} rows -> {table}"))
}
async fn cmd_delete(m: &ArgMatches) -> Result<i32> {
    let table = resolve_mutable_table_target(req_str(m, "table"), "delete")?;
    let (ids, where_pred) = (collect_strings(m, "id"), m.get_one::<String>("where").cloned());
    if ids.is_empty() && where_pred.is_none() {
        return Err(Error::Invalid("fg table delete requires at least one --id or --where".into()));
    }
    let conn = crate::connect(m, false).await?;
    if !ids.is_empty() {
        conn.rpc(Rpc::Delete { table: table.clone(), ids: ids.clone() }, vec![]).await?;
    }
    if let Some(ref predicate) = where_pred {
        conn.rpc(Rpc::DeleteWhere { table: table.clone(), predicate: predicate.clone() }, vec![]).await?;
    }
    print_json_or(m, json!({ "table": table, "deleted_ids": ids.len(), "where": where_pred }), || {
        format!("deleted from {table}")
    })
}

pub(crate) fn parse_run_opts(m: &ArgMatches, target: Option<String>) -> LaneRunOpts {
    LaneRunOpts {
        project: m.get_one::<String>("project").cloned(),
        target,
        limit: m.get_one::<u64>("limit").copied(),
        follow: m.get_flag("follow"),
        keep: collect_strings(m, "keep"),
        refresh: collect_strings(m, "refresh"),
        tag: m.get_one::<String>("tag").cloned(),
        scratch: m.get_flag("scratch"),
        replace: collect_strings(m, "replace"),
        var_files: collect_paths(m, "var_file"),
    }
}

fn req_str<'a>(m: &'a ArgMatches, id: &str) -> &'a str {
    m.get_one::<String>(id).expect("required")
}
fn collect_strings(m: &ArgMatches, id: &str) -> Vec<String> {
    m.get_many::<String>(id).map(|vs| vs.cloned().collect()).unwrap_or_default()
}
fn collect_paths(m: &ArgMatches, id: &str) -> Vec<PathBuf> {
    m.get_many::<String>(id).map(|vs| vs.map(PathBuf::from).collect()).unwrap_or_default()
}
fn env_store() -> Option<String> {
    std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty())
}
fn default_store(p: &str) -> String {
    crate::home().join(".fieldgraph").join(p).display().to_string()
}
fn stem_or_default(p: &Path) -> String {
    p.file_stem().and_then(|s| s.to_str()).filter(|s| !s.is_empty()).unwrap_or("default").to_owned()
}
fn print_pretty_json(v: &impl serde::Serialize) -> Result<i32> {
    println!("{}", serde_json::to_string_pretty(v).map_err(|e| Error::Failed(e.to_string()))?);
    Ok(0)
}
fn print_json_or(m: &ArgMatches, j: Value, text: impl FnOnce() -> String) -> Result<i32> {
    if m.get_flag("json") {
        println!("{j}");
    } else {
        println!("{}", text());
    }
    Ok(0)
}

async fn cmd_status(m: &ArgMatches) -> Result<i32> {
    let (path, var_files) = (PathBuf::from(req_str(m, "job")), collect_paths(m, "var_file"));
    let (conn, project, store) = connect_for_lane_meta(m, &path, &var_files, true).await?;
    let rep = lane_status::status_file_with_vars(&conn, &path, &var_files, &store, &project).await?;
    if m.get_flag("json") {
        print_pretty_json(&rep)
    } else {
        println!("{}", lane_status::format_status_report(&rep));
        Ok(0)
    }
}

async fn cmd_explain(m: &ArgMatches) -> Result<i32> {
    let ((path, tgt), vf) = (lane::split_target_spec(req_str(m, "spec")), collect_paths(m, "var_file"));
    let tgt = tgt.ok_or_else(|| Error::Invalid("fg explain requires <file>::<target>".into()))?;
    let (conn, proj, store) = connect_for_lane_meta(m, &path, &vf, true).await?;
    let rep = lane_status::explain_file_with_vars(&conn, &path, &tgt, &vf, &store, &proj).await?;
    if m.get_flag("json") {
        print_pretty_json(&rep)
    } else {
        println!("{}", lane_status::format_explain_report(&rep));
        Ok(0)
    }
}
fn is_lane_status(m: &ArgMatches) -> bool {
    let arg = m.get_one::<String>("job").map(String::as_str).unwrap_or_default();
    [".trun", ".tlane", ".lane"].iter().any(|ext| arg.ends_with(ext))
        || Path::new(arg).is_file()
        || !collect_paths(m, "var_file").is_empty()
}
fn resolve_profile(m: &ArgMatches, path: &Path) -> Result<Option<fg_lane::ProfileConfig>> {
    let Some(name) = m.get_one::<String>("profile") else { return Ok(None) };
    let err = || {
        Error::Invalid(format!("unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"))
    };
    Ok(Some(manifest_for(path).profiles.get(name).cloned().ok_or_else(err)?))
}
async fn connect_for_lane_meta(
    m: &ArgMatches,
    p: &Path,
    vf: &[PathBuf],
    ro: bool,
) -> Result<(crate::Conn, String, String)> {
    let prof = resolve_profile(m, p)?;
    let get = |k, f: fn(&fg_lane::ProfileConfig) -> Option<String>| {
        m.get_one::<String>(k).cloned().or_else(|| prof.as_ref().and_then(f))
    };
    let (cl, pr, st) = (
        get("cluster", |x| x.cluster.clone()),
        get("project", |x| x.project.clone()),
        get("store", |x| x.store.clone()),
    );
    if let Some(cluster) = cl {
        let proj = pr.unwrap_or_else(|| "default".into());
        let client = fg_embed::Client::new(fg_embed::dial_cluster(&cluster, Some(&proj)).await?);
        return Ok((crate::Conn::Cluster(client), proj, cluster));
    }
    let (proj, store) = match pr {
        Some(proj) => (proj.clone(), st.or_else(env_store).unwrap_or_else(|| default_store(&proj))),
        None => {
            let (_, low) = lane::lower_file_with_vars(p, false, vf)?;
            let proj = low.project.unwrap_or_else(|| stem_or_default(p));
            let store = st.or(low.default_store).or_else(env_store).unwrap_or_else(|| default_store(&proj));
            (proj, store)
        }
    };
    let cfg = Config::at(&store).await?;
    let local = if ro { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(Rpc::Open { project: proj.clone(), store: Some(store.clone()) }, vec![]).await?;
    Ok((crate::Conn::Local(local), proj, store))
}
async fn handle_lsp_custom(
    method: &str,
    params: &Value,
    cache: &mut HashMap<(String, String), Embed>,
) -> std::result::Result<Value, String> {
    let (se, sp) = (|e: Error| e.to_string(), |k| params.get(k).and_then(Value::as_str));
    let path = Path::new(sp("filePath").ok_or("missing filePath")?);
    let vf: Vec<_> = params
        .get("varFiles")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(|x| x.as_str().map(PathBuf::from)).collect())
        .unwrap_or_default();
    let (_, low) = lane::lower_file_with_vars(path, false, &vf).map_err(se)?;
    let proj = sp("project").map(str::to_owned).or(low.project).unwrap_or_else(|| stem_or_default(path));
    let store = sp("store")
        .map(str::to_owned)
        .or(low.default_store)
        .or_else(env_store)
        .unwrap_or_else(|| default_store(&proj));
    let key = (store.clone(), proj.clone());
    if !cache.contains_key(&key) {
        let local = Embed::open_readonly(Config::at(&store).await.map_err(se)?).await.map_err(se)?;
        local
            .rpc(Rpc::Open { project: proj.clone(), store: Some(store.clone()) }, vec![])
            .await
            .map_err(se)?;
        cache.insert(key.clone(), local);
    }
    let c = &cache[&key];
    let to_v = |v: serde_json::Result<Value>| v.map_err(|e| e.to_string());
    match method {
        "fg/plan" => to_v(serde_json::to_value(
            lane::plan_file_with_vars(c, path, sp("target"), &vf).await.map_err(se)?,
        )),
        "fg/status" => to_v(serde_json::to_value(
            lane_status::status_file_with_vars(c, path, &vf, &store, &proj).await.map_err(se)?,
        )),
        "fg/sql" => {
            let query = sp("query").ok_or("missing query")?.into();
            let (_, bs) =
                c.rpc(Rpc::Sql { query, params: "null".into(), ir: None }, vec![]).await.map_err(se)?;
            let nd = crate::cli::rows(crate::cli::Format::Json, &bs).map_err(se)?;
            let rows: Vec<Value> = nd
                .lines()
                .filter(|l| !l.trim().is_empty())
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect();
            Ok(json!({ "rows": rows }))
        }
        _ => Err(format!("unknown method: {method}")),
    }
}

pub(crate) fn parse_duration_ms(s: &str) -> Result<i64> {
    let s = s.trim();
    let units = [("ms", 1i64), ("s", 1_000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000)];
    let (num, mul) = units
        .iter()
        .find_map(|&(suf, m)| s.strip_suffix(suf).map(|n| (n.trim(), m)))
        .ok_or_else(|| Error::Invalid(format!("invalid duration '{s}' (use e.g. 7d, 24h, 60s)")))?;
    let v: i64 = num.parse().map_err(|_| Error::Invalid(format!("invalid duration '{s}'")))?;
    if v < 0 {
        return Err(Error::Invalid(format!("negative duration '{s}'")));
    }
    Ok(v.saturating_mul(mul))
}

pub(crate) fn parse_size_bytes(s: &str) -> Result<u64> {
    let raw = s.trim();
    if raw.is_empty() {
        return Err(Error::Invalid("empty byte size".into()));
    }
    if let Ok(v) = raw.parse::<u64>() {
        return Ok(v);
    }
    let lo = raw.to_ascii_lowercase();
    let find = |&(u, sh): &(&str, u32)| {
        [format!("{u}ib"), format!("{u}b"), u.into()]
            .into_iter()
            .find_map(|p| lo.strip_suffix(&p).map(|n| (n.trim(), 1u64 << sh)))
    };
    let (num, mul) = [("t", 40), ("g", 30), ("m", 20), ("k", 10)]
        .iter()
        .find_map(find)
        .or_else(|| lo.strip_suffix('b').map(|n| (n.trim(), 1)))
        .ok_or_else(|| Error::Invalid(format!("invalid byte size '{s}' (use e.g. 1GB, 512MB, 1048576)")))?;
    Ok(num
        .parse::<u64>()
        .map_err(|_| Error::Invalid(format!("invalid byte size '{s}'")))?
        .saturating_mul(mul))
}
pub(crate) fn parse_gc_budget(
    budget: Option<&str>,
    max_bytes: Option<&str>,
) -> Result<fg_model::edge::GcBudget> {
    let mut out = fg_model::edge::GcBudget::default();
    if let Some(b) = budget.map(str::trim) {
        if let Ok(c) = b.parse::<usize>() {
            out.max_containers = Some(c);
        } else {
            out.max_duration_ms = Some(parse_duration_ms(b)? as u64);
        }
    }
    if let Some(sz) = max_bytes {
        out.max_bytes = Some(parse_size_bytes(sz)?);
    }
    Ok(out)
}
pub(crate) fn extract_version_as_of(sql: &str) -> Option<String> {
    let (b, mut i, mut m) = (sql.as_bytes(), 0usize, 0usize);
    const KW: [&str; 4] = ["for", "version", "as", "of"];
    while let Some(&c) = b.get(i) {
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if m == 4 {
            let (s, e) = if matches!(c, b'\'' | b'"') {
                (i + 1, b[i + 1..].iter().position(|&x| x == c).map_or(b.len(), |p| i + 1 + p))
            } else {
                (
                    i,
                    b[i..]
                        .iter()
                        .position(|&x| x.is_ascii_whitespace() || matches!(x, b';' | b')' | b','))
                        .map_or(b.len(), |p| i + p),
                )
            };
            let id = sql[s..e].trim();
            return (!id.is_empty()).then(|| id.to_owned());
        }
        if c.is_ascii_alphanumeric() || c == b'_' {
            let e = b[i..]
                .iter()
                .position(|&x| !x.is_ascii_alphanumeric() && x != b'_')
                .map_or(b.len(), |p| i + p);
            let tok = &sql[i..e];
            m = if tok.eq_ignore_ascii_case(KW[m]) {
                m + 1
            } else {
                usize::from(tok.eq_ignore_ascii_case(KW[0]))
            };
            i = e;
        } else {
            i = if matches!(c, b'\'' | b'"') {
                b[i + 1..].iter().position(|&x| x == c).map_or(b.len(), |p| i + p + 2)
            } else {
                i + 1
            };
            m = 0;
        }
    }
    None
}
pub(crate) fn resolve_mutable_table_target(table: &str, op: &str) -> Result<String> {
    let Some((file, var)) = table.split_once("::") else { return Ok(table.to_owned()) };
    if file.is_empty() || var.is_empty() {
        return Err(Error::Invalid(format!("invalid table target '{table}' (expected <file.trun>::<var>)")));
    }
    let (_, lowered) = lane::lower_file_with_vars(Path::new(file), false, &[])?;
    let qualified = lowered.table_names.get(var).cloned().unwrap_or_else(|| var.to_owned());
    match lowered.seeds.get(&qualified).or_else(|| lowered.seeds.get(var)) {
        Some(fg_lane::tvar::TableSeed::Store(_)) => Ok(qualified),
        seed => {
            let kind = if seed.is_some() { "read-only" } else { "derived or unbound" };
            Err(Error::Invalid(format!(
                "cannot {op} to {kind} target '{var}' in {file} (must be bound via from_store(...) in .tvar)"
            )))
        }
    }
}
fn ve_store_uri(m: &ArgMatches) -> String {
    let proj = m.get_one::<String>("project").map(String::as_str).unwrap_or("default");
    m.get_one::<String>("store").cloned().or_else(env_store).unwrap_or_else(|| default_store(proj))
}
fn now_ms() -> i64 {
    std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64
}
async fn cmd_pin(m: &ArgMatches, pinned: bool) -> Result<i32> {
    let run_id = req_str(m, "run_id");
    fg_embed::ve_engine::VeEngine::open(&ve_store_uri(m)).await?.pin_run(run_id, pinned, now_ms()).await?;
    print_json_or(m, json!({ "run_id": run_id, "pinned": pinned }), || {
        format!("{} {run_id}", if pinned { "pinned" } else { "unpinned" })
    })
}
async fn cmd_scoped_sql(m: &ArgMatches) -> Result<i32> {
    let (file, mut sql) = (PathBuf::from(req_str(m, "query")), req_str(m, "sql").to_owned());
    let fmt = crate::cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let batches = if let Some(run_id) = extract_version_as_of(&sql) {
        let lower_st =
            || lane::lower_file_with_vars(&file, false, &[]).ok().and_then(|(_, l)| l.default_store);
        let uri = m.get_one::<String>("store").cloned().or_else(lower_st).unwrap_or_else(|| ve_store_uri(m));
        fg_embed::ve_engine::VeEngine::open(&uri).await?.query_sql_at_version(&run_id, &sql).await?
    } else {
        let (_, lowered) = lane::lower_file_with_vars(&file, false, &[])?;
        let mut pairs: Vec<_> = lowered.table_names.iter().collect();
        pairs.sort_by(|a, b| b.0.len().cmp(&a.0.len()));
        for (l, q) in pairs {
            sql = sql
                .replace(&format!("FROM {l}"), &format!("FROM \"{q}\""))
                .replace(&format!("JOIN {l}"), &format!("JOIN \"{q}\""));
        }
        let rpc = Rpc::Sql { query: sql, params: "null".into(), ir: None };
        crate::connect_readonly(m, false).await?.rpc(rpc, vec![]).await?.1
    };
    let out = crate::cli::rows(fmt, &batches)?;
    if !out.is_empty() {
        println!("{out}");
    }
    Ok(0)
}
async fn cmd_ve_gc(m: &ArgMatches) -> Result<i32> {
    let opt = |k| m.get_one::<String>(k).map(String::as_str);
    let ret = opt("older_than").map(parse_duration_ms).transpose()?.unwrap_or(7 * 86_400_000);
    let (dry, budget) = (m.get_flag("dry_run"), parse_gc_budget(opt("budget"), opt("max_bytes"))?);
    let ve = fg_embed::ve_engine::VeEngine::open(&ve_store_uri(m)).await?;
    let rep = ve.gc_live_global(now_ms(), ret, None, budget, dry).await?;
    let (t, d) = (rep.tombstoned.len(), rep.deleted.len());
    let pfx = if dry { "[dry-run] " } else { "" };
    print_json_or(m, json!({ "dry_run": dry, "tombstoned": t, "deleted": d }), || {
        format!("{pfx}tombstoned {t} containers, deleted {d} containers")
    })
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
