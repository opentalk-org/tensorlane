//! `.lane` CLI subcommands and interactive debugging / table-mutation primitives:
//! `check`, `plan`, `run`, `preview`, `trace`, `tag`, `append`, `upsert`, and `delete`.

use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_embed::lane::{self, LaneRunOpts, PlanEntry, PlanStatus};
use fg_embed::{Config, Embed, lane_status as ls, ve_engine::VeEngine};
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_model::edge::{GcBudget, SUPERGROUP_SIZE as SG_SZ};
use fg_model::{
    Error, Result,
    ids::{Domain, JobId, Key},
    rpc::Rpc,
};
use fg_store::ve_sql::{VeGroupBinding, VeTableSpec, VeTables, query_ve_sql};
use fg_store::ve_store::{read_group, read_supergroup_stats};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

type MetaConn = (crate::Conn, String, String);
type EmbedCache = HashMap<(String, String), Embed>;
type OptStr = Option<String>;

fn inv(m: impl Into<String>) -> Error {
    Error::Invalid(m.into())
}
fn fail(m: impl std::fmt::Display) -> Error {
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
        Some(("store", s)) if matches!(s.subcommand(), Some(("gc", sub)) if is_ve_gc(sub)) => {
            cmd_ve_gc(s.subcommand().unwrap().1).await?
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
        return Ok(out.push(path.to_path_buf()));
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
fn manifest_for(path: &Path) -> fg_lane::FgManifest {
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
async fn open_ve_for_store<'a>(m: &ArgMatches, ptr: &'a Option<String>) -> Option<(VeEngine, &'a str)> {
    let p = ptr.as_deref().filter(|_| m.get_one::<String>("cluster").is_none())?;
    Some((VeEngine::open(&ve_store_uri(m)).await.ok()?, p))
}
async fn cmd_write(m: &ArgMatches, upsert: bool) -> Result<i32> {
    let verb = if upsert { "upsert" } else { "append" };
    let (table, store_ptr) = resolve_mutable_table_target(req_str(m, "table"), verb)?;
    let (inp, t) = (req_str(m, "json_input"), table.clone());
    let rd = |p| std::fs::read_to_string(p).map_err(|e| inv(format!("read {p}: {e}")));
    let text = if Path::new(inp).is_file() { rd(inp)? } else { inp.to_owned() };
    let batch = lane::json_to_batch(&text)?;
    let (rows, rpc) =
        (batch.num_rows(), if upsert { Rpc::Upsert { table: t } } else { Rpc::Append { table: t } });
    crate::connect(m, false).await?.rpc(rpc, vec![batch.clone()]).await?;
    if let Some((ve, ptr)) = open_ve_for_store(m, &store_ptr).await {
        if upsert {
            let _ = ve.upsert_source(ptr, vec![], Some(&batch), now_ms()).await;
        } else {
            let tables = [(ptr.into(), TableSeed::Store(ptr.into()))].into();
            let tv = TvarBindings { tables, ..Default::default() };
            let _ = ve.append_from_tvar(&tv, ptr, &batch, now_ms()).await;
        }
    }
    print_json_or(m, json!({ "rows": rows }), || format!("{verb}ed {rows} rows -> {table}"))
}
async fn cmd_delete(m: &ArgMatches) -> Result<i32> {
    let (table, store_ptr) = resolve_mutable_table_target(req_str(m, "table"), "delete")?;
    let (ids, where_pred) = (collect_strings(m, "id"), m.get_one::<String>("where").cloned());
    if ids.is_empty() && where_pred.is_none() {
        return Err(inv("fg table delete requires at least one --id or --where"));
    }
    let conn = crate::connect(m, false).await?;
    if !ids.is_empty() {
        conn.rpc(Rpc::Delete { table: table.clone(), ids: ids.clone() }, vec![]).await?;
    }
    if let Some(ref predicate) = where_pred {
        conn.rpc(Rpc::DeleteWhere { table: table.clone(), predicate: predicate.clone() }, vec![]).await?;
    }
    if !ids.is_empty()
        && let Some((ve, ptr)) = open_ve_for_store(m, &store_ptr).await
    {
        let _ = ve.delete_source(ptr, &ids.iter().map(String::as_str).collect::<Vec<_>>(), now_ms()).await;
    }
    let j = json!({ "table": table, "deleted_ids": ids.len(), "where": where_pred });
    print_json_or(m, j, || format!("deleted from {table}"))
}
pub(crate) fn parse_run_opts(m: &ArgMatches, target: Option<String>) -> LaneRunOpts {
    let (g, f, s) = (|k| m.get_one::<String>(k).cloned(), |k| m.get_flag(k), |k| collect_strings(m, k));
    let (project, limit, follow, tag, scratch) =
        (g("project"), m.get_one("limit").copied(), f("follow"), g("tag"), f("scratch"));
    let (keep, refresh, replace, var_files) =
        (s("keep"), s("refresh"), s("replace"), collect_paths(m, "var_file"));
    LaneRunOpts { project, target, limit, follow, keep, refresh, tag, scratch, replace, var_files }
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
fn store_or_default(st: Option<String>, proj: &str) -> String {
    let env = || std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty());
    st.or_else(env).unwrap_or_else(|| crate::home().join(".fieldgraph").join(proj).display().to_string())
}
fn print_json_or(m: &ArgMatches, j: Value, text: impl FnOnce() -> String) -> Result<i32> {
    println!("{}", if m.get_flag("json") { j.to_string() } else { text() });
    Ok(0)
}
fn print_report(m: &ArgMatches, rep: &impl serde::Serialize, fmt: impl FnOnce() -> String) -> Result<i32> {
    let s = if m.get_flag("json") { serde_json::to_string_pretty(rep).map_err(fail)? } else { fmt() };
    println!("{s}");
    Ok(0)
}
async fn cmd_status(m: &ArgMatches) -> Result<i32> {
    let (path, vf) = (PathBuf::from(req_str(m, "job")), collect_paths(m, "var_file"));
    let (conn, proj, store) = connect_for_lane_meta(m, &path, &vf, true).await?;
    let rep = ls::status_file_with_vars(&conn, &path, &vf, &store, &proj).await?;
    print_report(m, &rep, || ls::format_status_report(&rep))
}
async fn cmd_explain(m: &ArgMatches) -> Result<i32> {
    let ((path, tgt), vf) = (lane::split_target_spec(req_str(m, "spec")), collect_paths(m, "var_file"));
    let tgt = tgt.ok_or_else(|| inv("fg explain requires <file>::<target>"))?;
    let (conn, proj, store) = connect_for_lane_meta(m, &path, &vf, true).await?;
    let rep = ls::explain_file_with_vars(&conn, &path, &tgt, &vf, &store, &proj).await?;
    print_report(m, &rep, || ls::format_explain_report(&rep))
}
fn is_lane_status(m: &ArgMatches) -> bool {
    let arg = m.get_one::<String>("job").map(String::as_str).unwrap_or_default();
    [".trun", ".tlane", ".lane"].iter().any(|ext| arg.ends_with(ext))
        || Path::new(arg).is_file()
        || !collect_paths(m, "var_file").is_empty()
}
fn resolve_profile(m: &ArgMatches, path: &Path) -> Result<Option<fg_lane::ProfileConfig>> {
    let Some(name) = m.get_one::<String>("profile") else { return Ok(None) };
    let err = || inv(format!("unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"));
    Ok(Some(manifest_for(path).profiles.get(name).cloned().ok_or_else(err)?))
}
fn resolve_store(p: &Path, vf: &[PathBuf], ps: (OptStr, OptStr), lo: bool) -> Result<(String, String)> {
    let (pr, st) = ps;
    if let (Some(proj), false) = (pr.as_ref(), lo) {
        return Ok((proj.clone(), store_or_default(st, proj)));
    }
    let (_, low) = lane::lower_file_with_vars(p, false, vf)?;
    let stem =
        || p.file_stem().and_then(|s| s.to_str()).filter(|s| !s.is_empty()).unwrap_or("default").to_owned();
    let proj = pr.or(low.project).unwrap_or_else(stem);
    Ok((proj.clone(), store_or_default(st.or(low.default_store), &proj)))
}
async fn open_local(store: &str, proj: &str, ro: bool) -> Result<Embed> {
    let cfg = Config::at(store).await?;
    let local = if ro { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(Rpc::Open { project: proj.to_owned(), store: Some(store.to_owned()) }, vec![]).await?;
    Ok(local)
}
async fn connect_for_lane_meta(m: &ArgMatches, p: &Path, vf: &[PathBuf], ro: bool) -> Result<MetaConn> {
    let pf = resolve_profile(m, p)?.unwrap_or_default();
    let g = |k, v| m.get_one::<String>(k).cloned().or(v);
    let (cl, pr, st) = (g("cluster", pf.cluster), g("project", pf.project), g("store", pf.store));
    if let Some(cluster) = cl {
        let proj = pr.unwrap_or_else(|| "default".into());
        let client = fg_embed::Client::new(fg_embed::dial_cluster(&cluster, Some(&proj)).await?);
        return Ok((crate::Conn::Cluster(client), proj, cluster));
    }
    let (proj, store) = resolve_store(p, vf, (pr, st), false)?;
    Ok((crate::Conn::Local(open_local(&store, &proj, ro).await?), proj, store))
}
async fn handle_lsp_custom(method: &str, params: &Value, cache: &mut EmbedCache) -> Result<Value> {
    let sp = |k| params.get(k).and_then(Value::as_str);
    let path = Path::new(sp("filePath").ok_or_else(|| inv("missing filePath"))?);
    let arr = params["varFiles"].as_array().into_iter().flatten();
    let vf: Vec<_> = arr.filter_map(Value::as_str).map(PathBuf::from).collect();
    let o = |k| sp(k).map(str::to_owned);
    let (proj, store) = resolve_store(path, &vf, (o("project"), o("store")), true)?;
    let key = (store.clone(), proj.clone());
    if !cache.contains_key(&key) {
        cache.insert(key.clone(), open_local(&store, &proj, true).await?);
    }
    let (c, to_v) = (&cache[&key], |v: serde_json::Result<Value>| v.map_err(fail));
    match method {
        "fg/plan" => to_v(serde_json::to_value(lane::plan_file_with_vars(c, path, sp("target"), &vf).await?)),
        "fg/status" => {
            to_v(serde_json::to_value(ls::status_file_with_vars(c, path, &vf, &store, &proj).await?))
        }
        "fg/sql" => {
            let query = sp("query").ok_or_else(|| inv("missing query"))?.into();
            let bs = c.rpc(Rpc::Sql { query, params: "null".into(), ir: None }, vec![]).await?.1;
            let nd = crate::cli::rows(crate::cli::Format::Json, &bs)?;
            let rows: Vec<Value> = nd.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
            Ok(json!({ "rows": rows }))
        }
        _ => Err(inv(format!("unknown method: {method}"))),
    }
}
pub(crate) fn parse_duration_ms(s: &str) -> Result<i64> {
    let (s, u) = (s.trim(), [("ms", 1i64), ("s", 1_000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000)]);
    let err = || inv(format!("invalid duration '{s}' (use e.g. 7d, 24h, 60s)"));
    let (num, mul) =
        u.iter().find_map(|&(suf, m)| s.strip_suffix(suf).map(|n| (n.trim(), m))).ok_or_else(err)?;
    let v: i64 = num.parse().map_err(|_| inv(format!("invalid duration '{s}'")))?;
    (v >= 0).then(|| v.saturating_mul(mul)).ok_or_else(|| inv(format!("negative duration '{s}'")))
}
pub(crate) fn parse_size_bytes(s: &str) -> Result<u64> {
    let raw = s.trim();
    if let Ok(v) = raw.parse() {
        return Ok(v);
    }
    let (lo, u) = (raw.to_ascii_lowercase(), [("t", 40u32), ("g", 30), ("m", 20), ("k", 10)]);
    let find = |&(k, sh): &(&str, u32)| {
        [format!("{k}ib"), format!("{k}b"), k.into()]
            .into_iter()
            .find_map(|p| lo.strip_suffix(&p).map(|n| (n.trim(), 1u64 << sh)))
    };
    let err = || inv(format!("invalid byte size '{s}' (use e.g. 1GB, 512MB, 1048576)"));
    let (num, mul) =
        u.iter().find_map(find).or_else(|| lo.strip_suffix('b').map(|n| (n.trim(), 1))).ok_or_else(err)?;
    Ok(num.parse::<u64>().map_err(|_| inv(format!("invalid byte size '{s}'")))?.saturating_mul(mul))
}
pub(crate) fn parse_gc_budget(budget: Option<&str>, max_bytes: Option<&str>) -> Result<GcBudget> {
    let mut out = GcBudget { max_bytes: max_bytes.map(parse_size_bytes).transpose()?, ..Default::default() };
    if let Some(b) = budget.map(str::trim) {
        match b.parse() {
            Ok(c) => out.max_containers = Some(c),
            Err(_) => out.max_duration_ms = Some(parse_duration_ms(b)? as u64),
        }
    }
    Ok(out)
}
fn next_sql_span(sql: &str, i: usize) -> (usize, bool) {
    let (b, id) = (sql.as_bytes(), |c: u8| c.is_ascii_alphanumeric() || c == b'_');
    match b[i] {
        c if id(c) => (b[i..].iter().position(|&x| !id(x)).map_or(b.len(), |p| i + p), true),
        c @ (b'\'' | b'"') => {
            let mut j = i + 1;
            while let Some(&x) = b.get(j) {
                j += 1;
                if x == c && b.get(j) == Some(&c) {
                    j += 1;
                } else if x == c {
                    break;
                }
            }
            (j, false)
        }
        b'-' if b.get(i + 1) == Some(&b'-') => {
            (b[i + 2..].iter().position(|&x| x == b'\n').map_or(b.len(), |p| i + 3 + p), false)
        }
        b'/' if b.get(i + 1) == Some(&b'*') => {
            (b[i + 2..].windows(2).position(|w| w == b"*/").map_or(b.len(), |p| i + 4 + p), false)
        }
        _ => (i + sql[i..].chars().next().unwrap().len_utf8(), false),
    }
}
pub(crate) fn extract_version_as_of(sql: &str) -> Option<String> {
    let (b, mut i, mut m) = (sql.as_bytes(), 0, 0);
    const KW: [&str; 4] = ["for", "version", "as", "of"];
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let (e, ident) = next_sql_span(sql, i);
        if m == 4 {
            let stop = |&x: &u8| x.is_ascii_whitespace() || b";),".contains(&x);
            let pos = || b[i..].iter().position(stop).map_or(b.len(), |p| i + p);
            let end = if matches!(b[i], b'\'' | b'"') { e } else { pos() };
            let id = sql[i..end].trim_matches(['\'', '"']).trim();
            return (!id.is_empty()).then(|| id.to_owned());
        }
        let eq = |k| ident && sql[i..e].eq_ignore_ascii_case(k);
        m = if eq(KW[m]) { m + 1 } else { usize::from(eq(KW[0])) };
        i = e;
    }
    None
}
pub(crate) fn resolve_mutable_table_target(table: &str, op: &str) -> Result<(String, Option<String>)> {
    let Some((file, var)) = table.split_once("::") else { return Ok((table.to_owned(), None)) };
    if file.is_empty() || var.is_empty() {
        return Err(inv(format!("invalid table target '{table}' (expected <file.trun>::<var>)")));
    }
    let (_, lowered) = lane::lower_file_with_vars(Path::new(file), false, &[])?;
    let q = lowered.table_names.get(var).cloned().unwrap_or_else(|| var.to_owned());
    match lowered.seeds.get(&q).or_else(|| lowered.seeds.get(var)) {
        Some(TableSeed::Store(ptr)) => Ok((q, Some(ptr.clone()))),
        seed => Err(inv(format!(
            "cannot {op} to {} target '{var}' in {file} (must be bound via from_store(...) in .tvar)",
            if seed.is_some() { "read-only" } else { "derived or unbound" }
        ))),
    }
}
fn ve_store_uri(m: &ArgMatches) -> String {
    let proj = m.get_one::<String>("project").map(String::as_str).unwrap_or("default");
    store_or_default(m.get_one::<String>("store").cloned(), proj)
}
fn now_ms() -> i64 {
    std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64
}
async fn cmd_pin(m: &ArgMatches, pinned: bool) -> Result<i32> {
    let id = req_str(m, "run_id");
    VeEngine::open(&ve_store_uri(m)).await?.pin_run(id, pinned, now_ms()).await?;
    let v = if pinned { "pinned" } else { "unpinned" };
    print_json_or(m, json!({ "run_id": id, "pinned": pinned }), || format!("{v} {id}"))
}
pub(crate) fn is_ve_gc(sub: &ArgMatches) -> bool {
    !sub.get_flag("cache") && sub.get_one::<String>("cluster").is_none()
}
pub(crate) fn rewrite_scoped_tables(sql: &str, tables: &BTreeMap<String, String>) -> String {
    let (b, mut i, mut expect, mut out) = (sql.as_bytes(), 0, false, String::with_capacity(sql.len()));
    let find = |t: &str| {
        tables.get(t).or_else(|| tables.iter().find(|(k, _)| k.eq_ignore_ascii_case(t)).map(|(_, v)| v))
    };
    while i < b.len() {
        let (e, ident) = if b[i].is_ascii_whitespace() { (i + 1, false) } else { next_sql_span(sql, i) };
        let tok = &sql[i..e];
        if let Some(q) = (ident && expect && b.get(e) != Some(&b'.')).then(|| find(tok)).flatten() {
            out.push_str(&format!("\"{q}\""));
            expect = false;
        } else {
            out.push_str(tok);
            if !b[i].is_ascii_whitespace() && !tok.starts_with("--") && !tok.starts_with("/*") {
                let kw = tok.eq_ignore_ascii_case("from") || tok.eq_ignore_ascii_case("join");
                expect = ident && (i == 0 || b[i - 1] != b'.') && kw;
            }
        }
        i = e;
    }
    out
}
pub(crate) async fn try_ve_tables(ve: &VeEngine, low: &fg_lane::Lowered) -> Option<VeTables> {
    let mut out = BTreeMap::new();
    for (local, qual) in &low.table_names {
        let c = match low.seeds.get(qual).or_else(|| low.seeds.get(local)) {
            Some(TableSeed::Store(p)) => p.as_str(),
            _ => local.as_str(),
        };
        let (mut gs, mut src) = (ve.catalog.source_groups(c).await.unwrap_or_default(), c);
        if gs.is_empty() && src != qual {
            (gs, src) = (ve.catalog.source_groups(qual).await.unwrap_or_default(), qual.as_str());
        }
        let Some(g0) = gs.first().map(|g| g.group) else { continue };
        let rb = read_group(&ve.store, g0).await.ok().and_then(|v| v.into_iter().next());
        let Some(rb) = rb else { continue };
        let (sc, gk) = (rb.schema(), gs.iter().map(|g| g.group).collect::<Vec<_>>());
        let bc: Vec<String> = sc.fields().iter().map(|f| f.name().clone()).collect();
        let mut st: BTreeMap<Key, BTreeMap<String, _>> = BTreeMap::new();
        for (slot, ch) in gk.chunks(SG_SZ).enumerate() {
            let tail = || Key::derive(Domain::Supergroup, &[src.as_bytes(), &(slot as u64).to_le_bytes()]);
            let sg = if ch.len() == SG_SZ { fg_logic::value_edge::supergroup_hash(ch) } else { tail() };
            for col in &bc {
                let e = Key::derive(Domain::Edge, &[b"__base_stats__", src.as_bytes(), col.as_bytes()]);
                for s in read_supergroup_stats(&ve.store, sg, e).await.unwrap_or_default() {
                    st.entry(s.group).or_default().insert(col.clone(), s);
                }
            }
        }
        let mk = |g: fg_store::ve_commit::SourceGroup| {
            let (group, del_bitmap, stats) = (g.group, g.del_bitmap, st.remove(&g.group).unwrap_or_default());
            VeGroupBinding { group, del_bitmap, mask_bits: None, stats, edge_overrides: BTreeMap::new() }
        };
        let groups = gs.into_iter().map(mk).collect();
        out.insert(local.clone(), VeTableSpec { schema: sc, base_cols: bc, groups });
    }
    (!out.is_empty()).then_some(out)
}
async fn cmd_scoped_sql(m: &ArgMatches) -> Result<i32> {
    let (file, sql) = (PathBuf::from(req_str(m, "query")), req_str(m, "sql").to_owned());
    let fmt = crate::cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let uri = |s: OptStr| m.get_one::<String>("store").cloned().or(s).unwrap_or_else(|| ve_store_uri(m));
    let batches = if let Some(run_id) = extract_version_as_of(&sql) {
        let st = lane::lower_file_with_vars(&file, false, &[]).ok().and_then(|(_, l)| l.default_store);
        VeEngine::open(&uri(st)).await?.query_sql_at_version(&run_id, &sql).await?
    } else {
        let low = lane::lower_file_with_vars(&file, false, &[])?.1;
        let mut bs = None;
        if m.get_one::<String>("cluster").is_none()
            && let Ok(ve) = VeEngine::open(&uri(low.default_store.clone())).await
            && let Some(vt) = try_ve_tables(&ve, &low).await
        {
            bs = query_ve_sql(&ve.store, &vt, &sql).await.ok();
        }
        match bs {
            Some(b) => b,
            None => {
                let query = rewrite_scoped_tables(&sql, &low.table_names);
                let rpc = Rpc::Sql { query, params: "null".into(), ir: None };
                crate::connect_readonly(m, false).await?.rpc(rpc, vec![]).await?.1
            }
        }
    };
    let out = crate::cli::rows(fmt, &batches)?;
    print!("{out}{}", if out.is_empty() { "" } else { "\n" });
    Ok(0)
}
async fn cmd_ve_gc(m: &ArgMatches) -> Result<i32> {
    let opt = |k| m.get_one::<String>(k).map(String::as_str);
    let ret = opt("older_than").map(parse_duration_ms).transpose()?.unwrap_or(7 * 86_400_000);
    let (dry, budget, uri) =
        (m.get_flag("dry_run"), parse_gc_budget(opt("budget"), opt("max_bytes"))?, ve_store_uri(m));
    let (ve, now) = (VeEngine::open(&uri).await?, now_ms());
    let lease = ve.catalog.min_active_lease_start_ms(now).await.ok().flatten();
    let rep = ve.gc_live_global(now, ret, lease, budget, dry).await?;
    let base = uri.strip_prefix("file://").unwrap_or(&uri);
    if !dry && !base.contains("://") && Path::new(base).join("_catalog/catalog.sqlite").is_file() {
        let rpc = Rpc::Gc { target: m.get_one::<String>("target").cloned() };
        let _ = crate::connect(m, false).await?.rpc(rpc, vec![]).await?;
    }
    let (t, d, pfx) = (rep.tombstoned.len(), rep.deleted.len(), if dry { "[dry-run] " } else { "" });
    let j = json!({ "dry_run": dry, "tombstoned": t, "deleted": d });
    print_json_or(m, j, || format!("{pfx}tombstoned {t} containers, deleted {d} containers"))
}
#[cfg(test)]
#[path = "tests/lane.rs"]
mod tests;
