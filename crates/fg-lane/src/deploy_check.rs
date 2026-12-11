//! Reference and deploy target validation for `tune`, `storage`, `worker`, and `run`.

use crate::ast::{Expr, Item, Lit, SqlPart};
use crate::check::{CheckReport, Diag};
use crate::dag::is_ident;
use crate::plan::{callee_name, expr_path, find_arg};

pub(crate) fn check_refs_and_deploy(report: &CheckReport, items: &[Item], diags: &mut Vec<Diag>) {
    let mut catch_all_seen = false;
    let err = |ds: &mut Vec<Diag>, span, message| ds.push(Diag { span, message });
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
                    err(diags, *sp, format!("invalid Batch cost expression '{ex}'"));
                }
                if let Some(arg) = find_arg(args, "cache") {
                    match &arg.value {
                        Expr::Lit(Lit::Str(s), _) if matches!(s.as_str(), "value" | "group") => {}
                        Expr::Lit(Lit::Str(s), sp) => err(
                            diags,
                            *sp,
                            format!("invalid tune cache mode '{s}'; expected \"value\" or \"group\""),
                        ),
                        _ => {
                            err(diags, arg.span, "tune `cache` option must be \"value\" or \"group\"".into())
                        }
                    }
                }
            }
            Item::Storage { target, .. } => check_target(report, target, "storage", diags),
            Item::Worker { name, args, span } => {
                for (k, hint) in [
                    ("gpu", "use 'vram = <size>' instead of 'gpu ='"),
                    ("memory", "use 'ram = <size>' instead of 'memory ='"),
                    (
                        "env",
                        "'env =' is removed; declare Python dependencies in each file's PEP 723 '# /// script' header",
                    ),
                ] {
                    if find_arg(args, k).is_some() {
                        err(diags, *span, format!("worker '{name}': {hint}"));
                    }
                }
                match find_arg(args, "ops").map(|a| &a.value) {
                    Some(Expr::List(xs, _)) => {
                        xs.iter().for_each(|x| check_target(report, x, "worker", diags))
                    }
                    v @ (None | Some(Expr::Lit(Lit::Str(_), _))) => {
                        if let Some(Expr::Lit(Lit::Str(s), sp)) = v
                            && s != "*"
                        {
                            err(diags, *sp, format!("worker '{name}' ops must be a list or \"*\""));
                        }
                        if catch_all_seen {
                            err(
                                diags,
                                *span,
                                format!(
                                    "duplicate catch-all worker '{name}' (only one worker may omit `ops` or use `ops = \"*\"`)"
                                ),
                            );
                        }
                        catch_all_seen = true;
                    }
                    Some(_) => err(diags, *span, format!("worker '{name}' ops must be a list or \"*\"")),
                }
            }
            Item::Run { args, .. } => {
                args.iter()
                    .filter(|a| a.name.is_none())
                    .for_each(|a| check_target(report, &a.value, "run", diags));
                let mut kept = std::collections::BTreeSet::new();
                if let Some(Expr::List(xs, _)) = find_arg(args, "keep").map(|a| &a.value) {
                    for x in xs {
                        check_target(report, x, "run keep", diags);
                        if let Some(path) = expr_path(x) {
                            kept.insert(path);
                        }
                    }
                }
                if let Some(Expr::List(xs, _)) = find_arg(args, "refresh").map(|a| &a.value) {
                    for x in xs {
                        if let Some(path) = expr_path(x)
                            && kept.contains(&path)
                        {
                            err(
                                diags,
                                x.span(),
                                format!(
                                    "op '{path}' cannot be in both keep and unconditional refresh; pass a SQL slice predicate to refresh a subset"
                                ),
                            );
                        }
                    }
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
            for p in parts {
                if let SqlPart::Interp(e) = p {
                    check_expr(report, e, diags);
                }
            }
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
    let mut err = |span, message| diags.push(Diag { span, message });
    match expr {
        Expr::Ident(n, sp) if !is_known(report, n) => err(*sp, format!("unknown {kind} target '{n}'")),
        Expr::Field { base, field, span } => {
            if expr_path(expr).is_some_and(|full| is_known(report, &full)) {
                return;
            }
            let Expr::Ident(root, _) = base.as_ref() else {
                if let Some(full) = expr_path(expr) {
                    err(*span, format!("unknown {kind} target '{full}'"));
                }
                return;
            };
            match (field.as_str(), report.tables.get(root)) {
                (f, Some(s)) if f != "*" && !s.is_open && !s.columns.contains_key(f) => {
                    err(*span, format!("unknown {kind} target column '{root}.{f}'"))
                }
                (_, None) if !is_known(report, root) => {
                    err(*span, format!("unknown {kind} target '{root}.{field}'"))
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
