//! `.lane` CLI subcommands and interactive debugging / table-mutation primitives:
//! `check`, `plan`, `run`, `preview`, `trace`, `tag`, `append`, `upsert`, and `delete`.

use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_embed::lane::{self, LaneRunOpts, PlanStatus};
use fg_embed::lane_status;
use fg_embed::{Config, Embed};
use fg_model::ids::JobId;
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use serde_json::json;
use std::path::{Path, PathBuf};

/// Add `.lane` and table-editing subcommands to `root`.
pub(crate) fn commands(root: Command, located: impl Fn(Command) -> Command) -> Command {
    let flag = |id: &'static str, long: &'static str, help: &'static str| {
        Arg::new(id).long(long).action(ArgAction::SetTrue).help(help)
    };
    let list = |id: &'static str, long: &'static str, help: &'static str| {
        Arg::new(id).long(long).action(ArgAction::Append).help(help)
    };
    let vf = || list("var_file", "var-file", "Override variables/seeds from a .tvar file");
    let check = located(
        Command::new("check")
            .about("Statically check a .tlane/.trun project")
            .arg(Arg::new("file").value_name("file.tlane|file.trun").required(true))
            .arg(flag("no_strict", "no-strict", "Disable strict type and SQL hygiene checks"))
            .arg(flag("fix", "fix", "Format .tlane/.trun files in place before checking"))
            .arg(flag("no_invalidate", "no-invalidate", "Fail if any op key differs from stored catalog"))
            .arg(flag("envs", "envs", "Resolve and print each worker environment and its ops"))
            .arg(vf()),
    );
    let fmt = Command::new("fmt")
        .about("Format .tlane/.trun files and embedded SQL blocks")
        .arg(Arg::new("paths").value_name("file_or_dir").num_args(1..).required(true))
        .arg(flag("check", "check", "Check if files are formatted without modifying them"));
    let plan = located(
        Command::new("plan")
            .about("Show cache-hit, stale, and new steps for a .tlane/.trun target")
            .arg(Arg::new("spec").value_name("file.trun[::target]").required(true))
            .arg(flag("all", "all", "Include internal plumbing nodes"))
            .arg(vf()),
    );
    let run = located(
        Command::new("run")
            .about("Execute a .tlane/.trun file or target")
            .arg(Arg::new("spec").value_name("file.trun[::target]").required(true))
            .arg(Arg::new("limit").long("limit").value_parser(clap::value_parser!(u64)))
            .arg(flag("follow", "follow", "Keep running in streaming follow mode"))
            .arg(list("keep", "keep", "Keep existing cached values for listed tables/columns"))
            .arg(list("refresh", "refresh", "Force recompute for listed tables/columns"))
            .arg(Arg::new("tag").long("tag").help("Tag the resulting job version"))
            .arg(flag("scratch", "scratch", "Run in an isolated temporary store"))
            .arg(list("replace", "replace", "Replace target table rows"))
            .arg(vf()),
    );
    let trace = located(
        Command::new("trace")
            .about("Trace a row's provenance, errors, and logs")
            .arg(Arg::new("table").required(true))
            .arg(Arg::new("id").long("id").required(true)),
    );
    let tag = located(
        Command::new("tag")
            .about("Pin and tag a job version")
            .arg(Arg::new("job").required(true))
            .arg(Arg::new("name").required(true)),
    );
    let json_cmd = |name: &'static str, about: &'static str| {
        located(
            Command::new(name)
                .about(about)
                .arg(Arg::new("table").required(true))
                .arg(Arg::new("json_input").value_name("json_file_or_inline").required(true)),
        )
    };
    let (append, upsert) = (
        json_cmd("append", "Append JSON rows to a table"),
        json_cmd("upsert", "Upsert JSON rows into a table"),
    );
    let delete = located(
        Command::new("delete")
            .about("Delete rows from a table by --id or --where predicate")
            .arg(Arg::new("table").required(true))
            .arg(list("id", "id", "Row _id(s) to delete"))
            .arg(Arg::new("where").long("where").help("SQL WHERE predicate for rows to delete")),
    );
    let lsp = Command::new("lsp").hide(true).about("Start .tlane Language Server over stdio").arg(flag(
        "no_strict",
        "no-strict",
        "Disable strict type and SQL hygiene checks",
    ));
    let codegen = Command::new("codegen")
        .about("Generate a Python types file from .tlane type declarations")
        .arg(Arg::new("file").required_unless_present("all"))
        .arg(Arg::new("out").long("out").required_unless_present("all"))
        .arg(
            Arg::new("style")
                .long("style")
                .default_value("dataclass")
                .value_parser(["dataclass", "typeddict"]),
        )
        .arg(flag("all", "all", "Run all [[codegen]] entries configured in fg.toml"));
    let export = Command::new("export")
        .about("Export a self-contained .tlane/.trun project bundle with a pruned fg.toml")
        .arg(Arg::new("file").required(true))
        .arg(Arg::new("out").long("out").required(true))
        .arg(flag("allow_local", "allow-local", "Allow exporting while fg.local.toml overrides are active"));
    let explain = located(
        Command::new("explain")
            .about("Explain why a .tlane/.trun target is stale or will recompute")
            .arg(Arg::new("spec").value_name("file.trun::target").required(true))
            .arg(vf()),
    );
    root.mut_subcommand("status", |s| s.arg(vf()))
        .mut_subcommand("table", |t| {
            t.subcommand(append).subcommand(upsert).subcommand(delete).subcommand(trace)
        })
        .mut_subcommand("job", |j| j.subcommand(tag))
        .subcommand(check)
        .subcommand(fmt)
        .subcommand(plan)
        .subcommand(explain)
        .subcommand(run)
        .subcommand(lsp)
        .subcommand(codegen)
        .subcommand(export)
}

/// Dispatch one of the `.tlane` / edit subcommands; returns `Ok(None)` if `m` is another command.
pub(crate) async fn dispatch(m: &ArgMatches) -> Result<Option<i32>> {
    match m.subcommand() {
        Some(("sql", sub)) if sub.get_one::<String>("sql").is_some() => Ok(Some(cmd_scoped_sql(sub).await?)),
        Some(("store", s))
            if matches!(s.subcommand(), Some(("gc", sub))
                if sub.get_flag("dry_run")
                    || sub.get_one::<String>("older_than").is_some()
                    || sub.get_one::<u64>("budget").is_some()) =>
        {
            let (_, sub) = s.subcommand().unwrap();
            Ok(Some(cmd_ve_gc(sub).await?))
        }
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
            let strict = !sub.get_flag("no_strict");
            let rt = tokio::runtime::Handle::current();
            let mut cache: std::collections::HashMap<(String, String), Embed> =
                std::collections::HashMap::new();
            tokio::task::block_in_place(|| {
                fg_lane::lsp::serve_stdio_with_handler(strict, |method, params| {
                    if !matches!(method, "fg/plan" | "fg/status" | "fg/sql") {
                        return None;
                    }
                    Some(rt.block_on(handle_lsp_custom(method, params, &mut cache)))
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
    if m.get_flag("all") {
        let cwd = std::env::current_dir().map_err(|e| Error::Failed(format!("cwd: {e}")))?;
        let manifest = fg_lane::FgManifest::load(&cwd);
        let base = manifest
            .root
            .as_deref()
            .ok_or_else(|| Error::Invalid("fg.toml not found in current or parent directories".into()))?;
        if manifest.codegen.is_empty() {
            return Err(Error::Invalid(format!(
                "no [[codegen]] entries found in {}/fg.toml",
                base.display()
            )));
        }
        for entry in &manifest.codegen {
            if entry.file.is_empty() || entry.out.is_empty() {
                return Err(Error::Invalid("[[codegen]] entry in fg.toml missing 'file' or 'out'".into()));
            }
            let abs = |p: &str| if Path::new(p).is_absolute() { PathBuf::from(p) } else { base.join(p) };
            let style = fg_lane::CodegenStyle::parse(&entry.style).map_err(Error::Invalid)?;
            let rep = fg_lane::generate_python_file(&abs(&entry.file), &abs(&entry.out), style)
                .map_err(|e| Error::Failed(e.to_string()))?;
            println!("generated {} types -> {}", rep.type_count, rep.out_file.display());
        }
        return Ok(0);
    }
    let file = Path::new(m.get_one::<String>("file").expect("required"));
    let out = Path::new(m.get_one::<String>("out").expect("required"));
    let style_str = m.get_one::<String>("style").expect("defaulted");
    let style = fg_lane::CodegenStyle::parse(style_str).map_err(Error::Invalid)?;
    let rep = fg_lane::generate_python_file(file, out, style).map_err(|e| Error::Failed(e.to_string()))?;
    println!("generated {} types -> {}", rep.type_count, rep.out_file.display());
    Ok(0)
}

async fn cmd_check(m: &ArgMatches) -> Result<i32> {
    let file = m.get_one::<String>("file").expect("required");
    if m.get_flag("fix") {
        let entry = Path::new(file);
        let targets =
            fg_lane::load_project(entry).map(|r| r.files).unwrap_or_else(|_| vec![entry.to_path_buf()]);
        let changed = format_paths(&targets, false)?;
        if changed > 0 && !m.get_flag("json") {
            println!("formatted {changed} file(s)");
        }
    }
    let strict = !m.get_flag("no_strict");
    let var_files = collect_paths(m, "var_file");
    let report = lane::check_file_with_vars(Path::new(file), strict, &var_files)?;
    let warnings_json: Vec<serde_json::Value> = report
        .warnings
        .iter()
        .map(|w| json!({ "line": w.span.line, "col": w.span.col, "message": w.message }))
        .collect();
    if !m.get_flag("json") {
        for w in &report.warnings {
            eprintln!("warning: {}:{}: {}", w.span.line, w.span.col, w.message);
        }
    }
    let (ops, tables, values, views, actors) =
        (report.ops.len(), report.tables.len(), report.values.len(), report.views.len(), report.actors.len());
    if m.get_flag("no_invalidate") {
        let (conn, project, _) = connect_for_lane_meta(m, Path::new(file), &var_files, true).await?;
        let (_, lowered) =
            lane::lower_file_with_project(Path::new(file), strict, &var_files, Some(&project))?;
        let plan = lane::plan_lowered(&conn, &lowered, Path::new(file).parent(), None).await?;
        if plan.stale > 0 {
            let stale: Vec<_> = plan
                .entries
                .iter()
                .filter(|e| matches!(e.status, PlanStatus::StaleOp | PlanStatus::StaleRecipe))
                .collect();
            if m.get_flag("json") {
                let inv: Vec<_> = stale
                    .iter()
                    .map(|e| {
                        let s = if e.status == PlanStatus::StaleOp { "stale_op" } else { "stale_recipe" };
                        json!({ "node": e.node, "op": e.op_name, "status": s })
                    })
                    .collect();
                println!(
                    "{}",
                    json!({ "ok": false, "ops": ops, "tables": tables, "values": values, "views": views, "actors": actors, "warnings": warnings_json, "invalidated": inv })
                );
            } else {
                for e in &stale {
                    let k = if e.status == PlanStatus::StaleOp { "stale(op)" } else { "stale(recipe)" };
                    match &e.op_name {
                        Some(op) => eprintln!("invalidated: {} [{k}] (op: {op})", e.node),
                        None => eprintln!("invalidated: {} [{k}]", e.node),
                    }
                }
            }
            return Ok(1);
        }
    }
    let resolved_envs = if m.get_flag("envs") {
        let (_, lowered_for_envs) = lane::lower_file_with_vars(Path::new(file), strict, &var_files)?;
        let reachable = lane::reachable_ops_for_lowered(&lowered_for_envs);
        let mut env_report = report.clone();
        if !reachable.is_empty() {
            env_report.ops.retain(|n, info| reachable.contains(n) || reachable.contains(&info.local_name));
        }
        let base_dir =
            Path::new(file).parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        Some(fg_embed::py_deps::inspect_job_envs(base_dir, &env_report, &lowered_for_envs.workers)?)
    } else {
        None
    };
    if m.get_flag("json") {
        let mut out = json!({ "ok": true, "ops": ops, "tables": tables, "values": values, "views": views, "actors": actors, "warnings": warnings_json });
        if let Some(envs) = &resolved_envs {
            out["envs_count"] = json!(envs.len());
            out["envs"] = json!(envs.iter().map(|e| json!({ "key": e.key, "source": e.source, "requires_python": e.requires_python, "dep_count": e.dep_count, "ops": e.ops })).collect::<Vec<_>>());
        }
        println!("{out}");
    } else if let Some(envs) = &resolved_envs {
        println!(
            "ok: {ops} ops, {tables} tables, {values} values, {views} views, {actors} actors, {} envs",
            envs.len()
        );
        for e in envs {
            let py = e.requires_python.as_deref().unwrap_or("default");
            println!(
                "  env {} ({}, py {}, {} deps, {} ops): {}",
                e.key,
                e.source,
                py,
                e.dep_count,
                e.ops.len(),
                e.ops.join(", ")
            );
        }
    } else {
        println!("ok: {ops} ops, {tables} tables, {values} values, {views} views, {actors} actors");
    }
    Ok(0)
}

fn cmd_fmt(m: &ArgMatches) -> Result<i32> {
    let check_only = m.get_flag("check");
    let mut files = Vec::new();
    for p in m.get_many::<String>("paths").expect("required") {
        collect_lane_files(Path::new(p), &mut files)?;
    }
    files.sort();
    files.dedup();
    let changed = format_paths(&files, check_only)?;
    if check_only {
        return Ok(if changed > 0 { 1 } else { 0 });
    }
    if changed > 0 {
        println!("formatted {changed} file(s)");
    } else {
        println!("already formatted ({} file(s))", files.len());
    }
    Ok(0)
}

fn collect_lane_files(path: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if path.is_file() {
        out.push(path.to_path_buf());
        return Ok(());
    }
    if !path.is_dir() {
        return Err(Error::Invalid(format!("path not found: {}", path.display())));
    }
    let mut entries: Vec<_> = std::fs::read_dir(path)
        .map_err(|e| Error::Failed(format!("read_dir {}: {e}", path.display())))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.path());
    for entry in entries {
        let p = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if p.is_dir() {
            if !name.starts_with('.') && !matches!(name.as_ref(), "target" | "node_modules" | "__pycache__") {
                collect_lane_files(&p, out)?;
            }
        } else if matches!(p.extension().and_then(|e| e.to_str()), Some("tlane" | "trun")) {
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
        let formatted = fg_lane::fmt::format_source(&src);
        if formatted != src {
            changed += 1;
            if check_only {
                println!("{}", path.display());
            } else {
                std::fs::write(path, &formatted)
                    .map_err(|e| Error::Failed(format!("write {}: {e}", path.display())))?;
            }
        }
    }
    Ok(changed)
}

async fn cmd_plan(m: &ArgMatches) -> Result<i32> {
    let spec = m.get_one::<String>("spec").expect("required");
    let (path, target) = lane::split_target_spec(spec);
    let var_files = collect_paths(m, "var_file");
    let conn = connect_for_lane_mode(m, &path, &var_files, true).await?;
    let report = lane::plan_file_with_vars(&conn, &path, target.as_deref(), &var_files).await?;
    if m.get_flag("json") {
        println!("{}", serde_json::to_string_pretty(&report).map_err(|e| Error::Failed(e.to_string()))?);
        return Ok(0);
    }
    let show_all = m.get_flag("all");
    let visible: Vec<_> = report.entries.iter().filter(|e| show_all || !is_internal_plan_node(e)).collect();
    let hidden = report.entries.len().saturating_sub(visible.len());
    let w_node = visible.iter().map(|e| e.node.len()).max().unwrap_or(4).max(4);
    let w_op = visible.iter().map(|e| e.op_name.as_deref().unwrap_or("-").len()).max().unwrap_or(2).max(2);
    println!("{:<w_node$}  {:<w_op$}  STATUS", "NODE", "OP");
    let (mut c, mut s, mut n) = (0usize, 0usize, 0usize);
    for entry in &visible {
        let status = match entry.status {
            PlanStatus::Cached => {
                c += 1;
                "cached"
            }
            PlanStatus::StaleOp => {
                s += 1;
                "stale(op)"
            }
            PlanStatus::StaleRecipe => {
                s += 1;
                "stale(recipe)"
            }
            PlanStatus::New => {
                n += 1;
                "new"
            }
        };
        println!("{:<w_node$}  {:<w_op$}  {status}", entry.node, entry.op_name.as_deref().unwrap_or("-"));
    }
    let extra = if hidden > 0 {
        format!(" ({hidden} internal nodes hidden; use --all to show)")
    } else {
        String::new()
    };
    println!("summary: {c} cached, {s} stale, {n} new{extra}");
    Ok(0)
}

fn is_internal_plan_node(e: &fg_embed::lane::PlanEntry) -> bool {
    if e.op_name.as_deref() == Some("_project") || e.node.contains("<-") {
        return true;
    }
    let leaf = e.node.rsplit('.').next().unwrap_or(&e.node);
    leaf.starts_with('_') && leaf.len() >= 9 && leaf[1..].bytes().all(|b| b.is_ascii_hexdigit())
}

fn check_prod_lockout(path: &Path, opts: &LaneRunOpts) -> Result<()> {
    if !opts.scratch && opts.tag.is_some() {
        let base_dir = std::fs::canonicalize(path)
            .ok()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .or_else(|| path.parent().filter(|p| !p.as_os_str().is_empty()).map(Path::to_path_buf))
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."));
        let manifest = fg_lane::FgManifest::load(&base_dir);
        if manifest.has_local_overrides() {
            return Err(Error::Invalid(
                "refusing tagged/prod run while fg.local.toml overrides are active (remove fg.local.toml or run with --scratch)"
                    .into(),
            ));
        }
    }
    Ok(())
}

async fn cmd_run(m: &ArgMatches) -> Result<i32> {
    let spec = m.get_one::<String>("spec").expect("required");
    let (path, target) = lane::split_target_spec(spec);
    let mut opts = parse_run_opts(m, target);
    if opts.project.is_none()
        && let Some(prof) = resolve_profile(m, &path)?
    {
        opts.project = prof.project;
    }
    check_prod_lockout(&path, &opts)?;
    let job = if opts.scratch {
        lane::run_scratch(&path, opts).await?
    } else {
        let conn = connect_for_lane(m, &path, &opts.var_files).await?;
        let job = lane::run_file(&conn, &path, opts).await?;
        let state = conn.wait(&job).await?;
        if state != fg_model::record::JobState::Succeeded {
            return Err(Error::Failed(format!("job {job} finished with status {state:?}")));
        }
        job
    };
    if m.get_flag("json") {
        println!("{}", json!({ "job": job.to_string() }));
    } else {
        println!("{job}");
    }
    Ok(0)
}

async fn cmd_trace(m: &ArgMatches) -> Result<i32> {
    let table = m.get_one::<String>("table").expect("required");
    let id = m.get_one::<String>("id").expect("required");
    let conn = crate::connect_readonly(m, false).await?;
    let report = lane::trace_row(&conn, table, id).await?;
    println!("{}", serde_json::to_string_pretty(&report).map_err(|e| Error::Failed(e.to_string()))?);
    Ok(0)
}

async fn cmd_tag(m: &ArgMatches) -> Result<i32> {
    let job: JobId = m.get_one::<String>("job").expect("required").parse()?;
    let name = m.get_one::<String>("name").expect("required");
    let conn = crate::connect(m, false).await?;
    conn.tag(job, name).await?;
    if m.get_flag("json") {
        println!("{}", json!({ "job": job.to_string(), "tag": name }));
    } else {
        println!("tagged {job} as {name}");
    }
    Ok(0)
}

async fn cmd_write(m: &ArgMatches, upsert: bool) -> Result<i32> {
    let table = m.get_one::<String>("table").expect("required").clone();
    let input = m.get_one::<String>("json_input").expect("required");
    let text = if Path::new(input).is_file() {
        std::fs::read_to_string(input).map_err(|e| Error::Invalid(format!("read {input}: {e}")))?
    } else {
        input.clone()
    };
    let batch = lane::json_to_batch(&text)?;
    let rows = batch.num_rows();
    let conn = crate::connect(m, false).await?;
    let rpc =
        if upsert { Rpc::Upsert { table: table.clone() } } else { Rpc::Append { table: table.clone() } };
    conn.rpc(rpc, vec![batch]).await?;
    if m.get_flag("json") {
        println!("{}", json!({ "rows": rows }));
    } else {
        println!("{} {rows} rows -> {table}", if upsert { "upserted" } else { "appended" });
    }
    Ok(0)
}

async fn cmd_delete(m: &ArgMatches) -> Result<i32> {
    let table = m.get_one::<String>("table").expect("required").clone();
    let ids = collect_strings(m, "id");
    let where_pred = m.get_one::<String>("where").cloned();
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
    if m.get_flag("json") {
        println!("{}", json!({ "table": table, "deleted_ids": ids.len(), "where": where_pred }));
    } else {
        println!("deleted from {table}");
    }
    Ok(0)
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

fn collect_strings(m: &ArgMatches, id: &str) -> Vec<String> {
    m.get_many::<String>(id).map(|vs| vs.cloned().collect()).unwrap_or_default()
}

fn collect_paths(m: &ArgMatches, id: &str) -> Vec<PathBuf> {
    m.get_many::<String>(id).map(|vs| vs.map(PathBuf::from).collect()).unwrap_or_default()
}

async fn cmd_status(m: &ArgMatches) -> Result<i32> {
    let (path, var_files) =
        (PathBuf::from(m.get_one::<String>("job").expect("required")), collect_paths(m, "var_file"));
    let (conn, project, store) = connect_for_lane_meta(m, &path, &var_files, true).await?;
    let rep = lane_status::status_file_with_vars(&conn, &path, &var_files, &store, &project).await?;
    let out = if m.get_flag("json") {
        serde_json::to_string_pretty(&rep).map_err(|e| Error::Failed(e.to_string()))?
    } else {
        lane_status::format_status_report(&rep)
    };
    println!("{out}");
    Ok(0)
}

async fn cmd_explain(m: &ArgMatches) -> Result<i32> {
    let (path, target) = lane::split_target_spec(m.get_one::<String>("spec").expect("required"));
    let target = target.ok_or_else(|| Error::Invalid("fg explain requires <file>::<target>".into()))?;
    let var_files = collect_paths(m, "var_file");
    let (conn, project, store) = connect_for_lane_meta(m, &path, &var_files, true).await?;
    let rep =
        lane_status::explain_file_with_vars(&conn, &path, &target, &var_files, &store, &project).await?;
    let out = if m.get_flag("json") {
        serde_json::to_string_pretty(&rep).map_err(|e| Error::Failed(e.to_string()))?
    } else {
        lane_status::format_explain_report(&rep)
    };
    println!("{out}");
    Ok(0)
}

fn is_lane_status(m: &ArgMatches) -> bool {
    let arg = m.get_one::<String>("job").map(String::as_str).unwrap_or_default();
    [".trun", ".tlane", ".lane"].iter().any(|ext| arg.ends_with(ext))
        || Path::new(arg).is_file()
        || !collect_paths(m, "var_file").is_empty()
}

/// Connect using CLI flags, falling back to `project("...", store = "...")` from the `.tlane`/`.trun` file.
async fn connect_for_lane(m: &ArgMatches, path: &Path, var_files: &[PathBuf]) -> Result<crate::Conn> {
    connect_for_lane_mode(m, path, var_files, false).await
}

async fn connect_for_lane_mode(
    m: &ArgMatches,
    path: &Path,
    var_files: &[PathBuf],
    readonly: bool,
) -> Result<crate::Conn> {
    Ok(connect_for_lane_meta(m, path, var_files, readonly).await?.0)
}

fn resolve_profile(m: &ArgMatches, path: &Path) -> Result<Option<fg_lane::ProfileConfig>> {
    let Some(name) = m.get_one::<String>("profile") else { return Ok(None) };
    let base_dir = std::fs::canonicalize(path)
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .or_else(|| path.parent().filter(|p| !p.as_os_str().is_empty()).map(Path::to_path_buf))
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    let manifest = fg_lane::FgManifest::load(&base_dir);
    let prof = manifest.profiles.get(name).ok_or_else(|| {
        Error::Invalid(format!("unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"))
    })?;
    Ok(Some(prof.clone()))
}

async fn connect_for_lane_meta(
    m: &ArgMatches,
    path: &Path,
    var_files: &[PathBuf],
    readonly: bool,
) -> Result<(crate::Conn, String, String)> {
    let fallback = |p: &str| crate::home().join(".fieldgraph").join(p).display().to_string();
    let env_store = || std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty());
    let prof = resolve_profile(m, path)?;
    let cluster_opt =
        m.get_one::<String>("cluster").cloned().or_else(|| prof.as_ref().and_then(|p| p.cluster.clone()));
    let project_opt =
        m.get_one::<String>("project").cloned().or_else(|| prof.as_ref().and_then(|p| p.project.clone()));
    let store_opt =
        m.get_one::<String>("store").cloned().or_else(|| prof.as_ref().and_then(|p| p.store.clone()));
    if let Some(cluster) = cluster_opt {
        let project = project_opt.unwrap_or_else(|| "default".into());
        let client = fg_embed::Client::new(fg_embed::dial_cluster(&cluster, Some(&project)).await?);
        return Ok((crate::Conn::Cluster(client), project, cluster));
    }
    let (project, store) = if let Some(project) = project_opt {
        let store = store_opt.or_else(env_store).unwrap_or_else(|| fallback(&project));
        (project, store)
    } else {
        let (_, lowered) = lane::lower_file_with_vars(path, false, var_files)?;
        let project = lowered.project.unwrap_or_else(|| {
            path.file_stem()
                .and_then(|s| s.to_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_owned()
        });
        let store =
            store_opt.or(lowered.default_store).or_else(env_store).unwrap_or_else(|| fallback(&project));
        (project, store)
    };
    let cfg = Config::at(&store).await?;
    let local = if readonly { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(Rpc::Open { project: project.clone(), store: Some(store.clone()) }, vec![]).await?;
    Ok((crate::Conn::Local(local), project, store))
}

async fn handle_lsp_custom(
    method: &str,
    params: &serde_json::Value,
    cache: &mut std::collections::HashMap<(String, String), Embed>,
) -> std::result::Result<serde_json::Value, String> {
    let file = params.get("filePath").and_then(|v| v.as_str()).ok_or("missing filePath")?;
    let path = Path::new(file);
    let var_files: Vec<PathBuf> = params
        .get("varFiles")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(PathBuf::from)).collect())
        .unwrap_or_default();
    let (_, lowered) = lane::lower_file_with_vars(path, false, &var_files).map_err(|e| e.to_string())?;
    let project =
        params.get("project").and_then(|v| v.as_str()).map(str::to_owned).or(lowered.project).unwrap_or_else(
            || {
                path.file_stem()
                    .and_then(|s| s.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default")
                    .to_owned()
            },
        );
    let store = params
        .get("store")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .or(lowered.default_store)
        .or_else(|| std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| crate::home().join(".fieldgraph").join(&project).display().to_string());
    let key = (store.clone(), project.clone());
    if !cache.contains_key(&key) {
        let cfg = Config::at(&store).await.map_err(|e| e.to_string())?;
        let local = Embed::open_readonly(cfg).await.map_err(|e| e.to_string())?;
        local
            .rpc(Rpc::Open { project: project.clone(), store: Some(store.clone()) }, vec![])
            .await
            .map_err(|e| e.to_string())?;
        cache.insert(key.clone(), local);
    }
    let client = &cache[&key];
    match method {
        "fg/plan" => {
            let target = params.get("target").and_then(|v| v.as_str());
            let rep = lane::plan_file_with_vars(client, path, target, &var_files)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(&rep).map_err(|e| e.to_string())
        }
        "fg/status" => {
            let rep = lane_status::status_file_with_vars(client, path, &var_files, &store, &project)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(&rep).map_err(|e| e.to_string())
        }
        "fg/sql" => {
            let query = params.get("query").and_then(|v| v.as_str()).ok_or("missing query")?;
            let (_, batches) = client
                .rpc(Rpc::Sql { query: query.into(), params: "null".into(), ir: None }, vec![])
                .await
                .map_err(|e| e.to_string())?;
            let ndjson = crate::cli::rows(crate::cli::Format::Json, &batches).map_err(|e| e.to_string())?;
            let rows: Vec<serde_json::Value> = ndjson
                .lines()
                .filter(|l| !l.trim().is_empty())
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect();
            Ok(json!({ "rows": rows }))
        }
        _ => Err(format!("unknown method: {method}")),
    }
}

fn parse_duration_ms(s: &str) -> Result<i64> {
    let s = s.trim();
    let units = [("ms", 1i64), ("s", 1_000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000)];
    let (num, mul) = units
        .iter()
        .find_map(|&(suf, m)| s.strip_suffix(suf).map(|n| (n, m)))
        .ok_or_else(|| Error::Invalid(format!("invalid duration '{s}' (use e.g. 7d, 24h, 60s)")))?;
    let v: i64 = num.parse().map_err(|_| Error::Invalid(format!("invalid duration '{s}'")))?;
    Ok(v.saturating_mul(mul))
}

async fn cmd_scoped_sql(m: &ArgMatches) -> Result<i32> {
    let file = PathBuf::from(m.get_one::<String>("query").expect("query"));
    let mut sql = m.get_one::<String>("sql").expect("sql").clone();
    let (_, lowered) = lane::lower_file_with_vars(&file, false, &[])?;
    let mut pairs: Vec<_> = lowered.table_names.iter().collect();
    pairs.sort_by(|a, b| b.0.len().cmp(&a.0.len()));
    for (l, q) in pairs {
        sql = sql
            .replace(&format!("FROM {l}"), &format!("FROM \"{q}\""))
            .replace(&format!("JOIN {l}"), &format!("JOIN \"{q}\""));
    }
    let fmt = crate::cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let rpc = Rpc::Sql { query: sql, params: "null".into(), ir: None };
    let out = crate::cli::rows(fmt, &crate::connect_readonly(m, false).await?.rpc(rpc, vec![]).await?.1)?;
    if !out.is_empty() {
        println!("{out}");
    }
    Ok(0)
}

async fn cmd_ve_gc(m: &ArgMatches) -> Result<i32> {
    let ret = m
        .get_one::<String>("older_than")
        .map(|s| parse_duration_ms(s))
        .transpose()?
        .unwrap_or(7 * 86_400_000);
    let (dry, budget) = (m.get_flag("dry_run"), m.get_one::<u64>("budget").copied());
    let proj = m.get_one::<String>("project").cloned().unwrap_or_else(|| "default".into());
    let uri = m
        .get_one::<String>("store")
        .cloned()
        .or_else(|| std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| crate::home().join(".fieldgraph").join(&proj).display().to_string());
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64;
    let rep = fg_embed::ve_engine::VeEngine::open(&uri)
        .await?
        .gc(&[], &Default::default(), now, ret, None, dry)
        .await?;
    let cap = |v: &[String]| budget.map_or(v.len(), |b| v.len().min(b as usize));
    println!(
        "{}tombstoned {} containers, deleted {} containers",
        if dry { "[dry-run] " } else { "" },
        cap(&rep.tombstoned),
        cap(&rep.deleted)
    );
    Ok(0)
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
