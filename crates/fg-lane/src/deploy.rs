//! Deploy/runtime lowering helpers for `tune`, `storage`, `worker`, `run`, and op specs.
use crate::ast::{Arg, Expr, Item, Lit};
use crate::check::CheckReport;
use crate::dag::{const_param, resolve_entry_source};
pub(crate) use crate::deploy_check::check_refs_and_deploy;
use crate::plan::{Lowered, RunSpec, expr_path, find_arg, is_call_opt};
use crate::pyast::PyParam;
use crate::tvar::{eval_num_with, eval_size_with, eval_str_list_with, eval_str_with};
use fg_logic::ir::{BatchSpec, Exec, Node, OpSpec, Param, Store, Target};
use fg_model::edge::CacheMode;
use fg_model::ids::{Domain, Key};
use fg_model::rpc::{Listing, RunOptions, Slice, SliceRows, TableOptions, WorkerDef};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};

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
                Expr::Field { base, field, .. } => Some(match expr_path(e) {
                    Some(full) if report.ops.contains_key(&full) => Listing { op: full, graph: None },
                    _ => Listing { op: field.clone(), graph: expr_path(base) },
                }),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let num = |k| find_arg(args, k).and_then(|a| eval_num_with(&a.value, vars));
    let vram = find_arg(args, "vram").and_then(|a| eval_size_with(&a.value, vars));
    WorkerDef {
        name: name.into(),
        ops,
        env: None,
        cpu: num("cpu").unwrap_or(1.0),
        gpu: if vram.is_some() { 1.0 } else { 0.0 },
        vram,
        memory: find_arg(args, "ram").and_then(|a| eval_size_with(&a.value, vars)).unwrap_or_default(),
        count: num("count").map_or(1, |n| n as u32),
        hosts: find_arg(args, "hosts").map(|a| eval_str_list_with(&a.value, vars)).unwrap_or_default(),
    }
}
pub(crate) fn parse_exec(args: &[Arg], vars: &BTreeMap<String, Expr>) -> Exec {
    let mut e = Exec::default();
    let num = |xs: &[Arg], k| find_arg(xs, k).and_then(|a| eval_num_with(&a.value, vars));
    e.retries = num(args, "retries").map_or(e.retries, |n| n as u32);
    e.concurrency = num(args, "concurrency").map_or(e.concurrency, |n| n as u32);
    if let Some(Expr::Lit(Lit::DurationMs(ms), _)) = find_arg(args, "timeout").map(|a| &a.value) {
        e.timeout_ms = Some(*ms);
    }
    e.profile = find_arg(args, "profile").and_then(|a| eval_str_with(&a.value, vars));
    if let Some(Expr::Call { args: ba, .. }) = find_arg(args, "batch").map(|a| &a.value) {
        let max_wait_ms = match find_arg(ba, "wait").map(|a| &a.value) {
            Some(Expr::Lit(Lit::DurationMs(ms), _)) => *ms as u32,
            _ => 0,
        };
        e.batch = Some(BatchSpec {
            max_items: num(ba, "max_items").map_or(32, |n| n as u32),
            max_cost: num(ba, "max_cost"),
            cost: find_arg(ba, "cost").and_then(|x| eval_str_with(&x.value, vars)),
            max_wait_ms,
        });
    }
    e
}
/// Splits `"s3://org-prod@2026-12-05"` into `("s3://org-prod", Some("2026-12-05"))`.
pub fn parse_fallback_spec(spec: &str) -> (&str, Option<&str>) {
    match spec.rsplit_once('@') {
        Some((u, t)) if !u.is_empty() && !t.is_empty() && !t.contains('/') => (u, Some(t)),
        _ => (spec, None),
    }
}
fn collect_fallbacks(base_dir: &Path, args: &[Arg], vars: &BTreeMap<String, Expr>, out: &mut Vec<String>) {
    let Some(fb) = find_arg(args, "fallback") else { return };
    let list = eval_str_list_with(&fb.value, vars);
    let items: Vec<_> =
        if list.is_empty() { eval_str_with(&fb.value, vars).into_iter().collect() } else { list };
    for s in items {
        let (uri, tag) = parse_fallback_spec(&s);
        let r = resolve_store_path(base_dir, uri);
        let resolved = tag.map_or(r.clone(), |t| format!("{r}@{t}"));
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
    abs.join(raw)
        .components()
        .fold(PathBuf::new(), |mut out, c| {
            match c {
                Component::CurDir => {}
                Component::ParentDir => _ = out.pop(),
                other => out.push(other),
            }
            out
        })
        .to_string_lossy()
        .into_owned()
}
pub(crate) fn parse_storage_opts(
    base_dir: &Path,
    args: &[Arg],
    vars: &BTreeMap<String, Expr>,
) -> TableOptions {
    let str_arg = |k| find_arg(args, k).and_then(|a| eval_str_with(&a.value, vars));
    TableOptions {
        store: str_arg("store").map(|s| resolve_store_path(base_dir, &s)),
        doc: str_arg("doc"),
        index: match find_arg(args, "index").map(|a| &a.value) {
            Some(Expr::List(xs, _)) => xs.iter().filter_map(|x| eval_str_with(x, vars)).collect(),
            _ => Vec::new(),
        },
        disk_cache: match find_arg(args, "disk").map(|a| &a.value) {
            Some(Expr::Lit(Lit::Bool(b), _)) => Some(*b),
            _ => None,
        },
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
    let mut opts = RunOptions {
        name: Some(name.into()),
        description: find_arg(args, "description").and_then(|a| eval_str_with(&a.value, vars)),
        follow: matches!(find_arg(args, "follow").map(|a| &a.value), Some(Expr::Lit(Lit::Bool(true), _))),
        limit: find_arg(args, "limit").and_then(|a| eval_num_with(&a.value, vars)).map(|n| n as u64),
        ..Default::default()
    };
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
    let claimed: BTreeSet<&str> =
        out.workers.iter().flat_map(|w| w.ops.iter().map(|l| l.op.as_str())).collect();
    fn op_name(n: &Node) -> Option<&str> {
        match n {
            Node::Column { op, .. }
            | Node::Rows { op, .. }
            | Node::Value { op, .. }
            | Node::Actor { op, .. } => Some(op.name.as_str()),
            _ => None,
        }
    }
    let unassigned: BTreeSet<_> = out
        .graph
        .nodes
        .values()
        .filter_map(op_name)
        .filter(|op| *op != "_project" && !claimed.contains(op))
        .map(str::to_owned)
        .collect();
    out.workers[idx].ops = unassigned.into_iter().map(|op| Listing { op, graph: None }).collect();
}
fn parse_cache_mode(args: &[Arg], vars: &BTreeMap<String, Expr>) -> Option<CacheMode> {
    match find_arg(args, "cache").and_then(|a| eval_str_with(&a.value, vars)).as_deref() {
        Some("value") => Some(CacheMode::Value),
        Some("group") => Some(CacheMode::Group),
        _ => None,
    }
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_deploy_config(
    base_dir: &Path,
    items: &[Item],
    report: &CheckReport,
    vars: &BTreeMap<String, Expr>,
    tunes: &mut HashMap<String, Exec>,
    storage: &mut HashMap<String, TableOptions>,
    cache_overrides: &mut HashMap<String, bool>,
    out: &mut Lowered,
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
                let (e, cm) = (parse_exec(args, vars), parse_cache_mode(args, vars));
                for n in targets.iter().filter_map(expr_path) {
                    if let Some(m) = cm {
                        out.op_cache_modes.insert(n.clone(), m);
                    }
                    tunes.insert(n, e.clone());
                }
            }
            Item::Storage { target, args, .. } => {
                if let Some(n) = expr_path(target) {
                    storage.insert(n.clone(), parse_storage_opts(base_dir, args, vars));
                    if let Some(Expr::Lit(Lit::Bool(b), _)) = find_arg(args, "cache").map(|a| &a.value) {
                        cache_overrides.insert(n, *b);
                    } else if let Some(m) = parse_cache_mode(args, vars) {
                        out.op_cache_modes.insert(n, m);
                    }
                }
                collect_fallbacks(base_dir, args, vars, &mut out.fallback_stores);
            }
            Item::Worker { name, args, .. } => out.workers.push(lower_worker(name, args, vars, report)),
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
                if let Some(p) = expr_path(&a.value)
                    && (report.tables.contains_key(&p)
                        || report.views.contains(&p)
                        || report.values.contains(&p))
                {
                    let r = resolve(&p);
                    if report.values.contains(&p) {
                        targets.insert(Target::Value(r));
                    } else {
                        targets.insert(Target::Table(r));
                    }
                } else if let Some(tbl) = expr_path(base) {
                    let col = eph_col.get(&(tbl.clone(), field.clone())).unwrap_or(field);
                    targets.insert(Target::Column { table: resolve(&tbl), column: col.clone() });
                }
            }
            Expr::Ident(n, _) => {
                let r = resolve(n);
                match writers_by_src.get(n) {
                    Some(ds) if ds.iter().any(|t| multi_tables.contains(t)) => targets
                        .extend(ds.iter().map(|t| Target::Writer { table: t.clone(), source: r.clone() })),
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
    let params = BTreeMap::from([("value".into(), pc), ("field".into(), fc)]);
    Node::Column { op: proj.clone(), params, constants: fk, store }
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
            (pos += 1, n).1
        });
        let p = lower_arg(&a.value);
        if let Param::Constant { hash, .. } = &p {
            h.update(k.as_bytes()).update(&hash.0);
        }
        params.insert(k, p);
    }
    (params, Key(h.finalize().as_bytes()[..16].try_into().unwrap()))
}
