//! Reference/deploy target checking and `tune`/`storage`/`worker`/`run` lowering helpers.

use crate::ast::{Arg, Expr, Item, Lit, SqlPart};
use crate::check::{CheckReport, Diag};
use crate::dag::{const_param, is_ident, resolve_entry_source};
use crate::plan::{Lowered, RunSpec, callee_name, expr_path, find_arg, is_call_opt};
use crate::pyast::PyParam;
use crate::tvar::{eval_num_with, eval_size_with, eval_str_list_with, eval_str_with};
use fg_logic::ir::{BatchSpec, Exec, Node, OpSpec, Param, Store, Target};
use fg_model::ids::{Domain, Key};
use fg_model::rpc::{Listing, RunOptions, Slice, SliceRows, TableOptions, WorkerDef};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

pub(crate) fn check_refs_and_deploy(report: &CheckReport, items: &[Item], diags: &mut Vec<Diag>) {
    let mut catch_all_seen = false;
    for item in items {
        match item {
            Item::Let { value, .. } | Item::OpDecl { value, .. } | Item::ActorDecl { value, .. } => {
                check_expr(report, value, diags)
            }
            Item::Tune { targets, args, .. } => {
                targets.iter().for_each(|t| check_target(report, t, "tune", diags));
                if let Some(Expr::Call { callee, args: ba, .. }) = find_arg(args, "batch").map(|a| &a.value)
                    && callee_name(callee) == Some("Batch")
                    && let Some(Expr::Lit(Lit::Str(ex), sp)) = find_arg(ba, "cost").map(|a| &a.value)
                    && (ex.is_empty() || !ex.split('.').all(is_ident))
                {
                    diags.push(Diag { span: *sp, message: format!("invalid Batch cost expression '{ex}'") });
                }
            }
            Item::Storage { target, .. } => check_target(report, target, "storage", diags),
            Item::Worker { name, args, span } => {
                if find_arg(args, "gpu").is_some() {
                    diags.push(Diag {
                        span: *span,
                        message: format!("worker '{name}': use 'vram = <size>' instead of 'gpu ='"),
                    });
                }
                if find_arg(args, "memory").is_some() {
                    diags.push(Diag {
                        span: *span,
                        message: format!("worker '{name}': use 'ram = <size>' instead of 'memory ='"),
                    });
                }
                if find_arg(args, "env").is_some() {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "worker '{name}': 'env =' is removed; declare Python dependencies in each file's PEP 723 '# /// script' header"
                        ),
                    });
                }
                match find_arg(args, "ops").map(|a| &a.value) {
                    Some(Expr::List(xs, _)) => {
                        xs.iter().for_each(|x| check_target(report, x, "worker", diags))
                    }
                    None | Some(Expr::Lit(Lit::Str(_), _)) => {
                        if let Some(Expr::Lit(Lit::Str(s), sp)) = find_arg(args, "ops").map(|a| &a.value)
                            && s != "*"
                        {
                            diags.push(Diag {
                                span: *sp,
                                message: format!("worker '{name}' ops must be a list or \"*\""),
                            });
                        }
                        if catch_all_seen {
                            diags.push(Diag {
                                span: *span,
                                message: format!("duplicate catch-all worker '{name}' (only one worker may omit `ops` or use `ops = \"*\"`)"),
                            });
                        }
                        catch_all_seen = true;
                    }
                    Some(_) => diags.push(Diag {
                        span: *span,
                        message: format!("worker '{name}' ops must be a list or \"*\""),
                    }),
                }
            }
            Item::Run { args, .. } => {
                args.iter()
                    .filter(|a| a.name.is_none())
                    .for_each(|a| check_target(report, &a.value, "run", diags));
                if let Some(Expr::List(xs, _)) = find_arg(args, "keep").map(|a| &a.value) {
                    xs.iter().for_each(|x| check_target(report, x, "run keep", diags));
                }
            }
            _ => {}
        }
    }
}

fn check_expr(report: &CheckReport, expr: &Expr, diags: &mut Vec<Diag>) {
    match expr {
        Expr::Field { base, field, span } => match base.as_ref() {
            Expr::Ident(tbl, _) if report.tables.contains_key(tbl) => {
                let s = &report.tables[tbl];
                if !s.is_open && !s.columns.contains_key(field) {
                    diags.push(Diag { span: *span, message: format!("unknown column '{tbl}.{field}'") });
                }
            }
            _ => check_expr(report, base, diags),
        },
        Expr::TableBlock(tb, _) => {
            tb.sources.iter().for_each(|s| check_expr(report, &s.expr, diags));
            tb.columns.iter().for_each(|c| check_expr(report, &c.value, diags));
            tb.inline_rows.iter().for_each(|r| check_expr(report, r, diags));
        }
        Expr::Spread(inner, _) | Expr::VersionAt { base: inner, .. } => check_expr(report, inner, diags),
        Expr::Call { callee: a, args, .. }
        | Expr::Actor { callee: a, args, .. }
        | Expr::Stream { target: a, args, .. } => {
            check_expr(report, a, diags);
            args.iter().for_each(|x| check_expr(report, &x.value, diags));
        }
        Expr::Sql { params, parts, .. } => {
            params.iter().for_each(|a| check_expr(report, &a.value, diags));
            parts.iter().for_each(|p| {
                if let SqlPart::Interp(e) = p {
                    check_expr(report, e, diags)
                }
            });
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| check_expr(report, x, diags)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| check_expr(report, v, diags)),
        Expr::Index { base: a, index: b, .. } | Expr::BinOp { lhs: a, rhs: b, .. } => {
            check_expr(report, a, diags);
            check_expr(report, b, diags);
        }
        Expr::Loop { body, .. } => check_refs_and_deploy(report, body, diags),
        Expr::Ident(_, _) | Expr::Lit(_, _) => {}
    }
}

fn check_target(report: &CheckReport, expr: &Expr, kind: &str, diags: &mut Vec<Diag>) {
    match expr {
        Expr::Ident(n, sp) if !is_known(report, n) => {
            diags.push(Diag { span: *sp, message: format!("unknown {kind} target '{n}'") });
        }
        Expr::Field { base, field, span } => {
            if let Some(full) = expr_path(expr)
                && is_known(report, &full)
            {
                return;
            }
            let Expr::Ident(root, _) = base.as_ref() else {
                if let Some(full) = expr_path(expr) {
                    diags.push(Diag { span: *span, message: format!("unknown {kind} target '{full}'") });
                }
                return;
            };
            match (field.as_str(), report.tables.get(root)) {
                (f, Some(s)) if f != "*" && !s.is_open && !s.columns.contains_key(f) => {
                    diags.push(Diag {
                        span: *span,
                        message: format!("unknown {kind} target column '{root}.{f}'"),
                    });
                }
                (_, None) if !is_known(report, root) => {
                    diags.push(Diag {
                        span: *span,
                        message: format!("unknown {kind} target '{root}.{field}'"),
                    });
                }
                _ => {}
            }
        }
        _ => {}
    }
}

fn is_known(r: &CheckReport, n: &str) -> bool {
    r.ops.contains_key(n)
        || r.tables.contains_key(n)
        || [&r.values, &r.actors, &r.views, &r.splits, &r.loops].iter().any(|s| s.contains(n))
}

pub(crate) fn lower_worker(
    name: &str,
    args: &[Arg],
    vars: &BTreeMap<String, Expr>,
    report: &CheckReport,
) -> WorkerDef {
    let ops = match find_arg(args, "ops").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => xs
            .iter()
            .filter_map(|e| match e {
                Expr::Ident(n, _) => Some(Listing { op: n.clone(), graph: None }),
                Expr::Field { base, field, .. } => {
                    if let Some(full) = expr_path(e)
                        && report.ops.contains_key(&full)
                    {
                        Some(Listing { op: full, graph: None })
                    } else {
                        Some(Listing { op: field.clone(), graph: expr_path(base) })
                    }
                }
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let num = |k| find_arg(args, k).and_then(|a| eval_num_with(&a.value, vars));
    let vram = find_arg(args, "vram").and_then(|a| eval_size_with(&a.value, vars));
    let gpu = if vram.is_some() { 1.0 } else { 0.0 };
    let memory = find_arg(args, "ram").and_then(|a| eval_size_with(&a.value, vars)).unwrap_or_default();
    WorkerDef {
        name: name.into(),
        ops,
        env: None,
        cpu: num("cpu").unwrap_or(1.0),
        gpu,
        vram,
        memory,
        count: num("count").map_or(1, |n| n as u32),
        hosts: find_arg(args, "hosts").map(|a| eval_str_list_with(&a.value, vars)).unwrap_or_default(),
    }
}

pub(crate) fn parse_exec(args: &[Arg], vars: &BTreeMap<String, Expr>) -> Exec {
    let mut e = Exec::default();
    let num = |xs: &[Arg], k| find_arg(xs, k).and_then(|a| eval_num_with(&a.value, vars));
    if let Some(n) = num(args, "retries") {
        e.retries = n as u32;
    }
    if let Some(n) = num(args, "concurrency") {
        e.concurrency = n as u32;
    }
    if let Some(Expr::Lit(Lit::DurationMs(ms), _)) = find_arg(args, "timeout").map(|a| &a.value) {
        e.timeout_ms = Some(*ms);
    }
    e.profile = find_arg(args, "profile").and_then(|a| eval_str_with(&a.value, vars));
    if let Some(Expr::Call { args: ba, .. }) = find_arg(args, "batch").map(|a| &a.value) {
        let wait = match find_arg(ba, "wait").map(|a| &a.value) {
            Some(Expr::Lit(Lit::DurationMs(ms), _)) => *ms as u32,
            _ => 0,
        };
        e.batch = Some(BatchSpec {
            max_items: num(ba, "max_items").map_or(32, |n| n as u32),
            max_cost: num(ba, "max_cost"),
            cost: find_arg(ba, "cost").and_then(|x| eval_str_with(&x.value, vars)),
            max_wait_ms: wait,
        });
    }
    e
}

/// Splits `"s3://org-prod@2026-12-05"` into `("s3://org-prod", Some("2026-12-05"))`.
pub fn parse_fallback_spec(spec: &str) -> (&str, Option<&str>) {
    if let Some((uri, tag)) = spec.rsplit_once('@')
        && !uri.is_empty()
        && !tag.is_empty()
        && !tag.contains('/')
    {
        return (uri, Some(tag));
    }
    (spec, None)
}

fn resolve_fallback_entry(base_dir: &Path, raw: &str) -> String {
    let (uri, tag) = parse_fallback_spec(raw);
    let resolved = resolve_store_path(base_dir, uri);
    match tag {
        Some(t) => format!("{resolved}@{t}"),
        None => resolved,
    }
}

fn collect_fallbacks(base_dir: &Path, args: &[Arg], vars: &BTreeMap<String, Expr>, out: &mut Vec<String>) {
    let Some(fb) = find_arg(args, "fallback") else { return };
    let list = eval_str_list_with(&fb.value, vars);
    let items: Vec<String> =
        if list.is_empty() { eval_str_with(&fb.value, vars).into_iter().collect() } else { list };
    for s in items {
        let resolved = resolve_fallback_entry(base_dir, &s);
        if !out.contains(&resolved) {
            out.push(resolved);
        }
    }
}

fn resolve_store_path(base_dir: &Path, raw: &str) -> String {
    if raw.contains("://") || Path::new(raw).is_absolute() {
        return raw.to_owned();
    }
    let abs = std::fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
    let mut out = std::path::PathBuf::new();
    for comp in abs.join(raw).components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out.to_string_lossy().into_owned()
}

pub(crate) fn parse_storage_opts(
    base_dir: &Path,
    args: &[Arg],
    vars: &BTreeMap<String, Expr>,
) -> TableOptions {
    let index = match find_arg(args, "index").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => xs.iter().filter_map(|x| eval_str_with(x, vars)).collect(),
        _ => Vec::new(),
    };
    let disk_cache = find_arg(args, "disk").and_then(|a| match &a.value {
        Expr::Lit(Lit::Bool(b), _) => Some(*b),
        _ => None,
    });
    TableOptions {
        store: find_arg(args, "store")
            .and_then(|a| eval_str_with(&a.value, vars))
            .map(|s| resolve_store_path(base_dir, &s)),
        doc: find_arg(args, "doc").and_then(|a| eval_str_with(&a.value, vars)),
        index,
        disk_cache,
        ..Default::default()
    }
}

pub(crate) fn parse_run_options(
    name: &str,
    args: &[Arg],
    tags: &mut Vec<String>,
    vars: &BTreeMap<String, Expr>,
    resolve: impl Fn(&str) -> String,
) -> RunOptions {
    let mut opts = RunOptions { name: Some(name.into()), ..Default::default() };
    opts.follow = matches!(find_arg(args, "follow").map(|a| &a.value), Some(Expr::Lit(Lit::Bool(true), _)));
    if let Some(n) = find_arg(args, "limit").and_then(|a| eval_num_with(&a.value, vars)) {
        opts.limit = Some(n as u64);
    }
    if let Some(tag) = find_arg(args, "tag").and_then(|a| eval_str_with(&a.value, vars)) {
        tags.push(tag.clone());
        opts.tag = Some(tag);
    }
    if let Some(Expr::List(xs, _)) = find_arg(args, "keep").map(|a| &a.value) {
        opts.keep = xs.iter().filter_map(expr_path).map(|s| resolve(&s)).collect();
    }
    match find_arg(args, "refresh").map(|a| &a.value) {
        Some(Expr::List(xs, _)) => {
            opts.refresh = xs.iter().filter_map(expr_path).map(|s| resolve(&s)).collect()
        }
        Some(Expr::Record(pairs, _)) => opts.slices.extend(pairs.iter().map(|(op, v)| {
            let tbl = resolve(&expr_path(v).unwrap_or_default());
            Slice {
                op: op.clone(),
                sql: format!("SELECT _id FROM {}", crate::names::quote_if_dotted(&tbl)),
                params: "null".into(),
                rows: SliceRows::Also,
            }
        })),
        _ => {}
    }
    opts
}

/// Assign any graph ops not claimed by an explicit worker to a catch-all worker (`ops` omitted or `"*"`).
pub(crate) fn fill_default_worker(out: &mut Lowered) {
    let Some(idx) = out.workers.iter().position(|w| w.ops.is_empty()) else { return };
    let claimed: BTreeSet<String> =
        out.workers.iter().flat_map(|w| w.ops.iter().map(|l| l.op.clone())).collect();
    let mut unassigned = BTreeSet::new();
    for node in out.graph.nodes.values() {
        let op = match node {
            fg_logic::ir::Node::Column { op, .. }
            | fg_logic::ir::Node::Rows { op, .. }
            | fg_logic::ir::Node::Value { op, .. }
            | fg_logic::ir::Node::Actor { op, .. } => &op.name,
            _ => continue,
        };
        if op != "_project" && !claimed.contains(op) {
            unassigned.insert(op.clone());
        }
    }
    out.workers[idx].ops = unassigned.into_iter().map(|op| Listing { op, graph: None }).collect();
}

pub(crate) fn collect_deploy_config(
    base_dir: &Path,
    items: &[Item],
    report: &CheckReport,
    vars: &BTreeMap<String, Expr>,
    tunes: &mut HashMap<String, Exec>,
    storage: &mut HashMap<String, TableOptions>,
    cache_overrides: &mut HashMap<String, bool>,
    out: &mut crate::plan::Lowered,
) {
    for item in items {
        match item {
            Item::Project { name, args, .. } => {
                out.project = Some(name.clone());
                out.default_store = find_arg(args, "store")
                    .and_then(|a| eval_str_with(&a.value, vars))
                    .map(|s| resolve_store_path(base_dir, &s));
                collect_fallbacks(base_dir, args, vars, &mut out.fallback_stores);
            }
            Item::Tune { targets, args, .. } => {
                let e = parse_exec(args, vars);
                targets.iter().filter_map(expr_path).for_each(|n| _ = tunes.insert(n, e.clone()));
            }
            Item::Storage { target, args, .. } => {
                if let Some(n) = expr_path(target) {
                    storage.insert(n.clone(), parse_storage_opts(base_dir, args, vars));
                    if let Some(Expr::Lit(Lit::Bool(b), _)) = find_arg(args, "cache").map(|a| &a.value) {
                        cache_overrides.insert(n, *b);
                    }
                }
                collect_fallbacks(base_dir, args, vars, &mut out.fallback_stores);
            }
            Item::Worker { name, args, span: _ } => out.workers.push(lower_worker(name, args, vars, report)),
            _ => {}
        }
    }
}

pub(crate) fn resolve_run_targets(
    args: &[Arg],
    report: &CheckReport,
    eph_col: &HashMap<(String, String), String>,
    writers_by_src: &HashMap<String, Vec<String>>,
    multi_tables: &BTreeSet<String>,
    resolve: impl Fn(&str) -> String,
) -> BTreeSet<Target> {
    let mut targets = BTreeSet::new();
    for a in args.iter().filter(|a| a.name.is_none()) {
        match &a.value {
            Expr::Field { base, field, .. } => {
                if let Expr::Ident(tbl, _) = base.as_ref() {
                    let col = eph_col.get(&(tbl.clone(), field.clone())).unwrap_or(field);
                    targets.insert(Target::Column { table: resolve(tbl), column: col.clone() });
                }
            }
            Expr::Ident(n, _) => {
                let r = resolve(n);
                match writers_by_src.get(n) {
                    Some(ds) if ds.iter().any(|t| multi_tables.contains(t)) => {
                        targets.extend(
                            ds.iter().map(|t| Target::Writer { table: t.clone(), source: r.clone() }),
                        );
                    }
                    _ if report.values.contains(n) => _ = targets.insert(Target::Value(r)),
                    _ => _ = targets.insert(Target::Table(r)),
                }
            }
            _ => {}
        }
    }
    targets
}

pub(crate) fn proj_field_node(proj: &OpSpec, parent: &str, field: &str, store: Store) -> Node {
    let pc = Param::Column { column: parent.into(), fields: Vec::new() };
    let fc = const_param(&serde_json::Value::String(field.into()));
    let fk = if let Param::Constant { hash, .. } = &fc { *hash } else { Key::default() };
    Node::Column {
        op: proj.clone(),
        params: BTreeMap::from([("value".into(), pc), ("field".into(), fc)]),
        constants: fk,
        store,
    }
}

pub(crate) struct RunCtx<'a> {
    pub report: &'a CheckReport,
    pub eph_bind: &'a HashMap<String, String>,
    pub eph_col: &'a HashMap<(String, String), String>,
    pub writers_by_src: &'a HashMap<String, Vec<String>>,
    pub multi_tables: &'a BTreeSet<String>,
    pub vars: &'a BTreeMap<String, Expr>,
}

pub(crate) fn lower_runs_into(items: &[Item], ctx: &RunCtx<'_>, out: &mut Lowered) {
    let resolve = |n: &str| ctx.eph_bind.get(n).cloned().unwrap_or_else(|| n.into());
    for item in items {
        let Item::Run { name, args, .. } = item else { continue };
        let targets =
            resolve_run_targets(args, ctx.report, ctx.eph_col, ctx.writers_by_src, ctx.multi_tables, resolve);
        let options = parse_run_options(name, args, &mut out.tags, ctx.vars, resolve);
        out.runs.insert(name.clone(), RunSpec { targets, options });
    }
}

pub(crate) fn build_op_spec(
    base_dir: &Path,
    report: &CheckReport,
    op_decls: &HashMap<String, (String, BTreeMap<String, Param>)>,
    tunes: &HashMap<String, Exec>,
    vars: &BTreeMap<String, Expr>,
    name: &str,
    args: &[Arg],
) -> OpSpec {
    let lookup = op_decls.get(name).map_or(name, |(c, _)| c.as_str());
    let (k, mut entry) = report.ops.get(lookup).map_or_else(
        || (Key::derive(Domain::Op, &[name.as_bytes()]), name.into()),
        |i| {
            let src = if !i.resolved_path.as_os_str().is_empty() {
                std::fs::canonicalize(&i.resolved_path)
                    .unwrap_or_else(|_| i.resolved_path.clone())
                    .to_string_lossy()
                    .into_owned()
            } else {
                resolve_entry_source(base_dir, &i.source)
            };
            (i.op_key, format!("{src}:{}", i.py_name))
        },
    );
    if let Some(r) = find_arg(args, "resume").and_then(|a| eval_str_with(&a.value, vars)) {
        entry.push_str(&format!("?resume={r}"));
    }
    let mut op = OpSpec::new(name, k, "python", &entry);
    if let Some((_, init)) = op_decls.get(name) {
        op.init = init.clone();
    }
    op.exec = tunes.get(name).or_else(|| tunes.get(lookup)).cloned().unwrap_or_default();
    op
}

pub(crate) fn bind_args_with_sig(
    sig: &[PyParam],
    args: &[Arg],
    mut lower_arg: impl FnMut(&Expr) -> Param,
) -> (BTreeMap<String, Param>, Key) {
    let (mut params, mut h, mut pos) = (BTreeMap::new(), blake3::Hasher::new(), 0usize);
    for a in args.iter().filter(|a| !is_call_opt(a)) {
        let k = a.name.clone().unwrap_or_else(|| {
            let n = sig.get(pos).map(|p| p.name.clone()).unwrap_or_else(|| format!("arg{pos}"));
            pos += 1;
            n
        });
        let p = lower_arg(&a.value);
        if let Param::Constant { hash, .. } = &p {
            h.update(k.as_bytes()).update(&hash.0);
        }
        params.insert(k, p);
    }
    (params, Key(h.finalize().as_bytes()[..16].try_into().unwrap()))
}
