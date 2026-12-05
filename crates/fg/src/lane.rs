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
    let var_file = || Arg::new("var_file").long("var-file").action(ArgAction::Append);

    let check = Command::new("check")
        .about("Statically check a .lane file")
        .arg(Arg::new("file").required(true))
        .arg(Arg::new("strict").long("strict").action(ArgAction::SetTrue))
        .arg(Arg::new("json").long("json").action(ArgAction::SetTrue))
        .arg(var_file());

    let plan = located(
        Command::new("plan")
            .about("Show static cache-hit and stale plan for a .lane file")
            .arg(Arg::new("spec").value_name("file.lane[::target]").required(true))
            .arg(var_file()),
    );

    let run = located(
        Command::new("run")
            .about("Execute a .lane file or target")
            .arg(Arg::new("spec").value_name("file.lane[::target]").required(true))
            .arg(Arg::new("limit").long("limit").value_parser(clap::value_parser!(u64)))
            .arg(Arg::new("follow").long("follow").action(ArgAction::SetTrue))
            .arg(Arg::new("keep").long("keep").action(ArgAction::Append))
            .arg(Arg::new("refresh").long("refresh").action(ArgAction::Append))
            .arg(Arg::new("tag").long("tag"))
            .arg(Arg::new("scratch").long("scratch").action(ArgAction::SetTrue))
            .arg(Arg::new("replace").long("replace").action(ArgAction::Append))
            .arg(var_file()),
    );

    let preview = located(
        Command::new("preview")
            .about("Preview a .lane target in scratch mode without modifying prod tables")
            .arg(Arg::new("spec").value_name("file.lane::target").required(true))
            .arg(Arg::new("limit").long("limit").default_value("10").value_parser(clap::value_parser!(usize)))
            .arg(Arg::new("id").long("id").action(ArgAction::Append)),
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

    let append = located(
        Command::new("append")
            .about("Append JSON rows to a table")
            .arg(Arg::new("table").required(true))
            .arg(Arg::new("json_input").value_name("json_file_or_inline").required(true)),
    );

    let upsert = located(
        Command::new("upsert")
            .about("Upsert JSON rows into a table")
            .arg(Arg::new("table").required(true))
            .arg(Arg::new("json_input").value_name("json_file_or_inline").required(true)),
    );

    let delete = located(
        Command::new("delete")
            .about("Delete rows from a table by --id or --where predicate")
            .arg(Arg::new("table").required(true))
            .arg(Arg::new("id").long("id").action(ArgAction::Append))
            .arg(Arg::new("where").long("where")),
    );

    let lsp = Command::new("lsp").about("Start .tlane Language Server over stdio");

    let codegen = Command::new("codegen")
        .about("Generate a zero-dependency Python types package from .tlane type declarations")
        .arg(Arg::new("file").required(true))
        .arg(Arg::new("out").long("out").required(true))
        .arg(Arg::new("package").long("package"))
        .arg(
            Arg::new("style")
                .long("style")
                .default_value("dataclass")
                .value_parser(["dataclass", "typeddict"]),
        );

    let explain = located(
        Command::new("explain")
            .about("Explain upstream root causes for a .lane target")
            .arg(Arg::new("spec").value_name("file.lane::target").required(true))
            .arg(var_file()),
    );

    root.mut_subcommand("status", |s| s.arg(var_file()))
        .subcommand(check)
        .subcommand(plan)
        .subcommand(explain)
        .subcommand(run)
        .subcommand(preview)
        .subcommand(trace)
        .subcommand(tag)
        .subcommand(append)
        .subcommand(upsert)
        .subcommand(delete)
        .subcommand(lsp)
        .subcommand(codegen)
}

/// Dispatch one of the `.lane` / edit subcommands; returns `Ok(None)` if `m` is another command.
pub(crate) async fn dispatch(m: &ArgMatches) -> Result<Option<i32>> {
    match m.subcommand() {
        Some(("check", sub)) => Ok(Some(cmd_check(sub)?)),
        Some(("status", sub)) if is_lane_status(sub) => Ok(Some(cmd_status(sub).await?)),
        Some(("plan", sub)) => Ok(Some(cmd_plan(sub).await?)),
        Some(("explain", sub)) => Ok(Some(cmd_explain(sub).await?)),
        Some(("run", sub)) => Ok(Some(cmd_run(sub).await?)),
        Some(("preview", sub)) => Ok(Some(cmd_preview(sub).await?)),
        Some(("trace", sub)) => Ok(Some(cmd_trace(sub).await?)),
        Some(("tag", sub)) => Ok(Some(cmd_tag(sub).await?)),
        Some(("append", sub)) => Ok(Some(cmd_write(sub, false).await?)),
        Some(("upsert", sub)) => Ok(Some(cmd_write(sub, true).await?)),
        Some(("delete", sub)) => Ok(Some(cmd_delete(sub).await?)),
        Some(("lsp", _)) => {
            fg_lane::lsp::serve_stdio().map_err(|e| Error::Failed(e.to_string()))?;
            Ok(Some(0))
        }
        Some(("codegen", sub)) => Ok(Some(cmd_codegen(sub)?)),
        _ => Ok(None),
    }
}

fn cmd_codegen(m: &ArgMatches) -> Result<i32> {
    let file = Path::new(m.get_one::<String>("file").expect("required"));
    let out = Path::new(m.get_one::<String>("out").expect("required"));
    let package = m.get_one::<String>("package").map(String::as_str);
    let style_str = m.get_one::<String>("style").expect("defaulted");
    let style = fg_lane::CodegenStyle::parse(style_str).map_err(Error::Invalid)?;
    let rep = fg_lane::generate_python_package(file, out, package, style)
        .map_err(|e| Error::Failed(e.to_string()))?;
    println!("generated {} types in package '{}' ({} files):", rep.type_count, rep.package, rep.files.len());
    for f in &rep.files {
        println!("  {}", f.display());
    }
    Ok(0)
}

fn cmd_check(m: &ArgMatches) -> Result<i32> {
    let file = m.get_one::<String>("file").expect("required");
    let strict = m.get_flag("strict");
    let var_files = collect_paths(m, "var_file");
    let report = lane::check_file_with_vars(Path::new(file), strict, &var_files)?;
    if m.get_flag("json") {
        let out = json!({
            "ok": true,
            "ops": report.ops.len(),
            "tables": report.tables.len(),
            "values": report.values.len(),
            "views": report.views.len(),
            "actors": report.actors.len(),
        });
        println!("{out}");
    } else {
        println!(
            "ok: {} ops, {} tables, {} values, {} views, {} actors",
            report.ops.len(),
            report.tables.len(),
            report.values.len(),
            report.views.len(),
            report.actors.len()
        );
    }
    Ok(0)
}

async fn cmd_plan(m: &ArgMatches) -> Result<i32> {
    let spec = m.get_one::<String>("spec").expect("required");
    let (path, target) = lane::split_target_spec(spec);
    let var_files = collect_paths(m, "var_file");
    let conn = connect_for_lane(m, &path, &var_files).await?;
    let report = lane::plan_file_with_vars(&conn, &path, target.as_deref(), &var_files).await?;
    if m.get_flag("json") {
        println!("{}", serde_json::to_string_pretty(&report).map_err(|e| Error::Failed(e.to_string()))?);
        return Ok(0);
    }
    for entry in &report.entries {
        let status = match entry.status {
            PlanStatus::Cached => "cached",
            PlanStatus::StaleOp => "stale(op)",
            PlanStatus::StaleRecipe => "stale(recipe)",
            PlanStatus::New => "new",
        };
        let op = entry.op_name.as_deref().unwrap_or("-");
        println!("{:<32} {:<24} {}", entry.node, op, status);
    }
    println!("summary: {} cached, {} stale, {} new", report.cached, report.stale, report.new_nodes);
    Ok(0)
}

async fn cmd_run(m: &ArgMatches) -> Result<i32> {
    let spec = m.get_one::<String>("spec").expect("required");
    let (path, target) = lane::split_target_spec(spec);
    let opts = parse_run_opts(m, target);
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

async fn cmd_preview(m: &ArgMatches) -> Result<i32> {
    let spec = m.get_one::<String>("spec").expect("required");
    let limit = *m.get_one::<usize>("limit").expect("defaulted");
    let ids = collect_strings(m, "id");
    let (path, _) = lane::split_target_spec(spec);
    let conn = connect_for_lane(m, &path, &[]).await?;
    let report = lane::preview(&conn, spec, limit, ids).await?;
    println!("{}", serde_json::to_string_pretty(&report).map_err(|e| Error::Failed(e.to_string()))?);
    Ok(0)
}

async fn cmd_trace(m: &ArgMatches) -> Result<i32> {
    let table = m.get_one::<String>("table").expect("required");
    let id = m.get_one::<String>("id").expect("required");
    let conn = crate::connect(m, false).await?;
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
    let rpc = if upsert { Rpc::Upsert { table } } else { Rpc::Append { table } };
    conn.rpc(rpc, vec![batch]).await?;
    if m.get_flag("json") {
        println!("{}", json!({ "rows": rows }));
    }
    Ok(0)
}

async fn cmd_delete(m: &ArgMatches) -> Result<i32> {
    let table = m.get_one::<String>("table").expect("required").clone();
    let ids = collect_strings(m, "id");
    let where_pred = m.get_one::<String>("where").cloned();
    if ids.is_empty() && where_pred.is_none() {
        return Err(Error::Invalid("fg delete requires at least one --id or --where".into()));
    }
    let conn = crate::connect(m, false).await?;
    if !ids.is_empty() {
        conn.rpc(Rpc::Delete { table: table.clone(), ids }, vec![]).await?;
    }
    if let Some(predicate) = where_pred {
        conn.rpc(Rpc::DeleteWhere { table, predicate }, vec![]).await?;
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
    let (path, var_files) = (PathBuf::from(m.get_one::<String>("job").expect("required")), collect_paths(m, "var_file"));
    let (conn, project, store) = connect_for_lane_meta(m, &path, &var_files).await?;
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
    let (conn, project, store) = connect_for_lane_meta(m, &path, &var_files).await?;
    let rep = lane_status::explain_file_with_vars(&conn, &path, &target, &var_files, &store, &project).await?;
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

/// Connect using CLI flags, falling back to `project("...", store = "...")` from the `.lane` file.
async fn connect_for_lane(m: &ArgMatches, path: &Path, var_files: &[PathBuf]) -> Result<crate::Conn> {
    Ok(connect_for_lane_meta(m, path, var_files).await?.0)
}

async fn connect_for_lane_meta(
    m: &ArgMatches,
    path: &Path,
    var_files: &[PathBuf],
) -> Result<(crate::Conn, String, String)> {
    let fallback = |p: &str| crate::home().join(".fieldgraph").join(p).display().to_string();
    let env_store = || std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty());
    if let Some(cluster) = m.get_one::<String>("cluster").cloned() {
        let project = m.get_one::<String>("project").cloned().unwrap_or_else(|| "default".into());
        return Ok((crate::connect(m, false).await?, project, cluster));
    }
    if let Some(project) = m.get_one::<String>("project").cloned() {
        let store = m.get_one::<String>("store").cloned().or_else(env_store).unwrap_or_else(|| fallback(&project));
        return Ok((crate::connect(m, false).await?, project, store));
    }
    let (_, lowered) = lane::lower_file_with_vars(path, false, var_files)?;
    let project = lowered.project.unwrap_or_else(|| {
        path.file_stem().and_then(|s| s.to_str()).filter(|s| !s.is_empty()).unwrap_or("default").to_owned()
    });
    let store = m.get_one::<String>("store").cloned().or(lowered.default_store).or_else(env_store).unwrap_or_else(|| fallback(&project));
    let local = Embed::open(Config::at(&store).await?).await?;
    local.rpc(Rpc::Open { project: project.clone(), store: Some(store.clone()) }, vec![]).await?;
    Ok((crate::Conn::Local(local), project, store))
}

#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
