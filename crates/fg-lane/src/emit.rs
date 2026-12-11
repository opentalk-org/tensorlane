//! Clean, minimal 3-file snapshot emitter (`tlane`, `trun`, `tvar`) driven strictly by `PrunedGraph`.

use crate::ast::{Arg, Expr, Item, PyImportItem, TypeBody};
use crate::check::CheckReport;
use crate::emit_expr::{
    collect_expr_idents, collect_item_idents, collect_pat_types, collect_type_expr_names,
    collect_type_names_from_str, fmt_args, fmt_expr, fmt_inline_seed, fmt_str_lit, fmt_tlane_item,
    sanitize_ident,
};
use crate::fmt::format_source;
use crate::names::{default_namespace, resolve_project};
use crate::plan::{expr_path, is_const_binding};
use crate::prune::PrunedGraph;
use crate::resolve::Resolved;
use crate::tvar::TableSeed;
use fg_logic::ir::{Name, Target};
use fg_model::rpc::RunOptions;
use std::collections::{BTreeMap, BTreeSet};

/// Clean, self-contained pruned source files for one executed job (stored in `fg.jobs`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrunedSnapshot {
    pub tlane: String,
    pub trun: String,
    pub tvar: Option<String>,
}

/// Emit clean `tlane`, `trun`, and optional `tvar` strings from a [`PrunedGraph`].
/// Returns `None` if `pruned.lowered.resolved` is absent.
pub fn emit_pruned_snapshot(
    pruned: &PrunedGraph,
    report: Option<&CheckReport>,
    run_opts: &RunOptions,
    target_name: Option<&str>,
) -> Option<PrunedSnapshot> {
    let resolved = pruned.lowered.resolved.as_deref()?;
    let dotted = collect_dotted_syms(&resolved.items);
    let (mut kept_items, kept_cols) = select_graph_items(pruned, resolved);

    let mut used_idents = BTreeSet::new();
    for &idx in &kept_items {
        collect_item_idents(&resolved.items[idx], kept_cols.get(&idx), &mut used_idents);
    }
    while {
        let mut added = false;
        for (idx, item) in resolved.items.iter().enumerate() {
            if kept_items.contains(&idx) {
                continue;
            }
            let keep = match item {
                Item::Let { pat, value, .. }
                    if is_const_binding(value) || matches!(value, Expr::Ident(..)) =>
                {
                    pat.bound_names().iter().any(|n| used_idents.contains(*n))
                }
                Item::OpDecl { name, .. } | Item::ActorDecl { name, .. } => {
                    used_idents.contains(name) || pruned.reach_ops.contains(name)
                }
                _ => false,
            };
            if keep {
                kept_items.insert(idx);
                collect_item_idents(item, None, &mut used_idents);
                added = true;
            }
        }
        added
    } {}

    let kept_types = select_kept_types(resolved, &kept_items, &kept_cols, &pruned.reach_ops, report);
    let tlane =
        emit_tlane(resolved, &kept_items, &kept_cols, &kept_types, &used_idents, &pruned.reach_ops, &dotted);
    let (trun_raw, trun_idents) = emit_trun(pruned, resolved, run_opts, target_name, &used_idents, &dotted);
    used_idents.extend(trun_idents);
    let tvar = emit_tvar(pruned, resolved, &used_idents, &dotted);
    let proj = resolve_project(pruned.lowered.project.as_deref(), None, &resolved.entry);
    let mut trun_lines = vec![match &pruned.lowered.default_store {
        Some(s) => format!("project({}, store = {})", fmt_str_lit(&proj), fmt_str_lit(s)),
        None => format!("project({})", fmt_str_lit(&proj)),
    }];
    trun_lines.extend(tvar.is_some().then(|| "vars \"./pipeline.tvar\"".into()));
    trun_lines.push("import \"./pipeline.tlane\"".into());
    if !trun_raw.is_empty() {
        trun_lines.extend([String::new(), trun_raw]);
    }
    Some(PrunedSnapshot {
        tlane: format_source(&tlane),
        trun: format_source(&trun_lines.join("\n")),
        tvar: tvar.map(|s| format_source(&s)),
    })
}

fn collect_dotted_syms(items: &[Item]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for item in items {
        match item {
            Item::Let { pat, .. } => {
                out.extend(pat.bound_names().into_iter().filter(|n| n.contains('.')).map(str::to_owned))
            }
            Item::OpDecl { name, .. } | Item::ActorDecl { name, .. } if name.contains('.') => {
                out.insert(name.clone());
            }
            _ => {}
        }
    }
    out
}

fn select_graph_items(
    pruned: &PrunedGraph,
    resolved: &Resolved,
) -> (BTreeSet<usize>, BTreeMap<usize, BTreeSet<usize>>) {
    let (mut kept_items, mut kept_cols) = (BTreeSet::new(), BTreeMap::<usize, BTreeSet<usize>>::new());
    for n in &pruned.reach_nodes {
        if let Some(&(item_idx, col_opt)) = pruned.lowered.node_origin.get(n) {
            kept_items.insert(item_idx);
            if let Some(ci) = col_opt {
                kept_cols.entry(item_idx).or_default().insert(ci);
            }
        }
    }
    for (idx, item) in resolved.items.iter().enumerate() {
        match item {
            Item::Let { pat, value: Expr::TableBlock(..), .. } => {
                let logical = pat.bound_names()[0];
                let qual = pruned.lowered.table_names.get(logical).map_or(logical, String::as_str);
                if pruned.reach_tables.contains(qual) || pruned.reach_tables.contains(logical) {
                    kept_items.insert(idx);
                    kept_cols.entry(idx).or_default();
                }
            }
            Item::Let { pat, value: Expr::Actor { .. }, .. } => {
                let logical = pat.bound_names()[0];
                if pruned.reach_nodes.contains(&Name::Actor(logical.into()))
                    || pruned.reach_ops.contains(logical)
                {
                    kept_items.insert(idx);
                }
            }
            Item::OpDecl { name, .. } | Item::ActorDecl { name, .. }
                if pruned.reach_ops.contains(name)
                    || pruned.reach_nodes.contains(&Name::Actor(name.clone())) =>
            {
                kept_items.insert(idx);
            }
            _ => {}
        }
    }
    (kept_items, kept_cols)
}

fn select_kept_types(
    resolved: &Resolved,
    kept_items: &BTreeSet<usize>,
    kept_cols: &BTreeMap<usize, BTreeSet<usize>>,
    reach_ops: &BTreeSet<String>,
    report: Option<&CheckReport>,
) -> BTreeSet<String> {
    let mut used = BTreeSet::new();
    for &idx in kept_items {
        if let Item::Let { pat, value, .. } = &resolved.items[idx] {
            collect_pat_types(pat, &mut used);
            if let Expr::TableBlock(tb, _) = value {
                used.extend(tb.base_type.iter().cloned());
                tb.fields.iter().for_each(|f| collect_type_expr_names(&f.ty, &mut used));
                let kc = kept_cols.get(&idx);
                for (_, col) in
                    tb.columns.iter().enumerate().filter(|(ci, _)| kc.is_none_or(|ks| ks.contains(ci)))
                {
                    collect_pat_types(&col.pat, &mut used);
                }
                for src in &tb.sources {
                    if let Expr::Index { index, .. } = &src.expr
                        && let Expr::Ident(ty, _) = index.as_ref()
                    {
                        used.insert(ty.clone());
                    }
                }
            }
        }
    }
    if let Some(rep) = report {
        for (op_name, info) in &rep.ops {
            if reach_ops.contains(op_name) || reach_ops.contains(&info.local_name) {
                for ty in info
                    .symbol
                    .params()
                    .iter()
                    .filter_map(|p| p.annotation.as_deref())
                    .chain(info.symbol.return_type())
                {
                    collect_type_names_from_str(ty, &mut used);
                }
            }
        }
    }
    while {
        let before = used.len();
        for item in &resolved.items {
            if let Item::Type(td) = item
                && used.contains(&td.name)
            {
                match &td.body {
                    TypeBody::Record(fs) => fs.iter().for_each(|f| collect_type_expr_names(&f.ty, &mut used)),
                    TypeBody::Union(ms) => used.extend(ms.iter().cloned()),
                }
            }
        }
        used.len() != before
    } {}
    used
}

fn emit_tlane(
    resolved: &Resolved,
    kept_items: &BTreeSet<usize>,
    kept_cols: &BTreeMap<usize, BTreeSet<usize>>,
    kept_types: &BTreeSet<String>,
    used_idents: &BTreeSet<String>,
    reach_ops: &BTreeSet<String>,
    dotted: &BTreeSet<String>,
) -> String {
    let ns = resolved
        .items
        .iter()
        .rev()
        .find_map(|it| match it {
            Item::Namespace { name, .. } => Some(name.clone()),
            _ => None,
        })
        .unwrap_or_else(|| default_namespace(&resolved.entry));
    let mut parts = vec![format!("namespace {}", sanitize_ident(&ns))];
    let base_dir = resolved.entry.parent().unwrap_or_else(|| std::path::Path::new("."));
    for (idx, item) in resolved.items.iter().enumerate() {
        match item {
            Item::PyImport { source, items, span } => {
                let filt: Vec<PyImportItem> = items
                    .iter()
                    .filter(|it| {
                        let ln = it.local_name();
                        used_idents.contains(ln) || reach_ops.contains(ln) || kept_types.contains(ln)
                    })
                    .cloned()
                    .collect();
                if !filt.is_empty() {
                    let resolved_src = crate::pyast::resolve_py_source(source, base_dir)
                        .ok()
                        .map(|p| p.canonicalize().unwrap_or(p).to_string_lossy().into_owned())
                        .unwrap_or_else(|| source.clone());
                    let pi = Item::PyImport { source: resolved_src, items: filt, span: *span };
                    parts.push(fmt_tlane_item(&pi, None, dotted));
                }
            }
            Item::Type(td) if kept_types.contains(&td.name) => parts.push(fmt_tlane_item(item, None, dotted)),
            Item::OpDecl { .. } | Item::ActorDecl { .. } | Item::Let { .. } if kept_items.contains(&idx) => {
                parts.push(fmt_tlane_item(item, kept_cols.get(&idx), dotted));
            }
            _ => {}
        }
    }
    parts.join("\n\n")
}

fn emit_trun(
    pruned: &PrunedGraph,
    resolved: &Resolved,
    run_opts: &RunOptions,
    target_name: Option<&str>,
    used_idents: &BTreeSet<String>,
    dotted: &BTreeSet<String>,
) -> (String, BTreeSet<String>) {
    let (mut lines, mut extra) = (Vec::new(), BTreeSet::new());
    let q2l: BTreeMap<&str, &str> =
        pruned.lowered.table_names.iter().map(|(l, q)| (q.as_str(), l.as_str())).collect();
    for item in &resolved.items {
        match item {
            Item::Tune { targets, args, .. } => {
                let kept_t: Vec<String> = targets
                    .iter()
                    .filter(|t| {
                        expr_path(t)
                            .is_some_and(|p| pruned.reach_ops.contains(&p) || used_idents.contains(&p))
                    })
                    .map(|t| fmt_expr(t, dotted))
                    .collect();
                if !kept_t.is_empty() {
                    args.iter().for_each(|a| collect_expr_idents(&a.value, &mut extra));
                    let ts = if kept_t.len() == 1 {
                        kept_t[0].clone()
                    } else {
                        format!("[{}]", kept_t.join(", "))
                    };
                    lines.push(format!("tune {ts}({})", fmt_args(args, dotted)));
                }
            }
            Item::Storage { target, args, .. } => {
                if let Some(p) = expr_path(target) {
                    let qual = pruned.lowered.table_names.get(&p).map_or(p.as_str(), String::as_str);
                    if pruned.reach_tables.contains(qual) || pruned.reach_tables.contains(&p) {
                        args.iter().for_each(|a| collect_expr_idents(&a.value, &mut extra));
                        lines.push(format!(
                            "storage {}({})",
                            fmt_expr(target, dotted),
                            fmt_args(args, dotted)
                        ));
                    }
                }
            }
            Item::Worker { name, args, .. } => {
                if let Some(w_line) = fmt_filtered_worker(name, args, &pruned.reach_ops, dotted) {
                    args.iter().for_each(|a| collect_expr_idents(&a.value, &mut extra));
                    lines.push(w_line);
                }
            }
            _ => {}
        }
    }
    let run_name = target_name.filter(|t| pruned.lowered.runs.contains_key(*t)).unwrap_or("main");
    let map_t = |q: &str| sanitize_ident(q2l.get(q).copied().unwrap_or(q));
    let mut r_args: Vec<String> = pruned
        .lowered
        .graph
        .targets
        .iter()
        .map(|t| match t {
            Target::Table(tbl) | Target::Writer { table: tbl, .. } => map_t(tbl),
            Target::Column { table, column } => format!("{}.{column}", map_t(table)),
            Target::Value(v) => sanitize_ident(v),
        })
        .collect();
    r_args.extend(run_opts.limit.map(|l| format!("limit = {l}")));
    r_args.extend(run_opts.follow.then(|| "follow = true".into()));
    r_args.extend(run_opts.tag.as_ref().map(|t| format!("tag = {}", fmt_str_lit(t))));
    r_args.extend(run_opts.description.as_ref().map(|d| format!("description = {}", fmt_str_lit(d))));
    let map_list = |xs: &[String]| xs.iter().map(|k| map_t(k)).collect::<Vec<_>>().join(", ");
    for (k, xs) in [("keep", &run_opts.keep), ("refresh", &run_opts.refresh)] {
        if !xs.is_empty() {
            r_args.push(format!("{k} = [{}]", map_list(xs)));
        }
    }
    lines.push(format!("run {}({})", sanitize_ident(run_name), r_args.join(", ")));
    (lines.join("\n"), extra)
}

fn fmt_filtered_worker(
    name: &str,
    args: &[Arg],
    reach: &BTreeSet<String>,
    dotted: &BTreeSet<String>,
) -> Option<String> {
    let mut out = Vec::new();
    for a in args {
        if a.name.as_deref() == Some("ops")
            && let Expr::List(xs, _) = &a.value
            && !xs.is_empty()
        {
            let kept: Vec<_> = xs
                .iter()
                .filter(|x| expr_path(x).is_some_and(|p| reach.contains(&p)))
                .map(|x| fmt_expr(x, dotted))
                .collect();
            if kept.is_empty() {
                return None;
            }
            out.push(format!("ops = [{}]", kept.join(", ")));
        } else {
            out.push(a.name.as_ref().map_or_else(
                || fmt_expr(&a.value, dotted),
                |k| format!("{k} = {}", fmt_expr(&a.value, dotted)),
            ));
        }
    }
    Some(format!("worker {}({})", sanitize_ident(name), out.join(", ")))
}

fn emit_tvar(
    pruned: &PrunedGraph,
    resolved: &Resolved,
    used: &BTreeSet<String>,
    dotted: &BTreeSet<String>,
) -> Option<String> {
    let mut lines = Vec::new();
    for (k, seed) in &resolved.vars.tables {
        let q = pruned.lowered.table_names.get(k).map_or(k.as_str(), String::as_str);
        if pruned.reach_tables.contains(q) || pruned.reach_tables.contains(k) {
            let v = match seed {
                TableSeed::Jsonl(p) => format!("from_jsonl({})", fmt_str_lit(&p.display().to_string())),
                TableSeed::Parquet(u) => format!("from_parquet({})", fmt_str_lit(u)),
                TableSeed::Store(s) => format!("from_store({})", fmt_str_lit(s)),
                TableSeed::Inline(rs) => fmt_inline_seed(rs),
            };
            lines.push(format!("{} = {v}", sanitize_ident(k)));
        }
    }
    for (k, e) in resolved.vars.scalars.iter().filter(|(k, _)| used.contains(*k)) {
        lines.push(format!("{} = {}", sanitize_ident(k), fmt_expr(e, dotted)));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}
