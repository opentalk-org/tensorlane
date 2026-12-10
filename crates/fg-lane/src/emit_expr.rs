//! AST expression/item formatting and identifier/type collection for pruned snapshot emission.

use crate::ast::{
    Arg, BinOp, ColDef, Expr, Item, Lit, Pattern, SqlPart, TableBlock, Tier, TypeBody, TypeDecl, TypeExpr,
};
use crate::plan::expr_path;
use std::collections::BTreeSet;

pub(crate) fn sanitize_ident(s: &str) -> String {
    s.replace('.', "__")
}

pub(crate) fn fmt_tier(t: Tier) -> &'static str {
    match t {
        Tier::Ephemeral => "=",
        Tier::Cached => "~=",
        Tier::Stored => "$=",
        Tier::DiskCached => "$~=",
    }
}

pub(crate) fn fmt_type_expr(ty: &TypeExpr) -> String {
    match ty {
        TypeExpr::Named(n) => sanitize_ident(n),
        TypeExpr::List(t) => format!("list[{}]", fmt_type_expr(t)),
        TypeExpr::Dict(k, v) => format!("dict[{}, {}]", fmt_type_expr(k), fmt_type_expr(v)),
        TypeExpr::Optional(t) => format!("{}?", fmt_type_expr(t)),
    }
}

pub(crate) fn fmt_pat(pat: &Pattern) -> String {
    match pat {
        Pattern::Ident(n, _) => sanitize_ident(n),
        Pattern::Typed { name, ty, .. } => format!("{}: {}", sanitize_ident(name), fmt_type_expr(ty)),
        Pattern::Tuple(ps, _) => {
            format!("({})", ps.iter().map(fmt_pat).collect::<Vec<_>>().join(", "))
        }
    }
}

pub(crate) fn fmt_inline_seed(rows: &[serde_json::Value]) -> String {
    let one = |v: &serde_json::Value| {
        v.as_object().map_or_else(
            || v.to_string(),
            |m| {
                format!("{{ {} }}", m.iter().map(|(k, v)| format!("{k}: {v}")).collect::<Vec<_>>().join(", "))
            },
        )
    };
    format!("[{}]", rows.iter().map(one).collect::<Vec<_>>().join(", "))
}

pub(crate) fn fmt_str_lit(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

pub(crate) fn fmt_lit(lit: &Lit) -> String {
    match lit {
        Lit::Str(s) => fmt_str_lit(s),
        Lit::Int(i) => i.to_string(),
        Lit::Float(f) => {
            let s = f.to_string();
            if s.contains(['.', 'e', 'E']) { s } else { format!("{s}.0") }
        }
        Lit::Bool(b) => b.to_string(),
        Lit::None => "none".into(),
        Lit::DurationMs(ms) => [(3_600_000, "h"), (60_000, "m"), (1_000, "s")]
            .into_iter()
            .find_map(|(m, u)| (*ms > 0 && ms % m == 0).then(|| format!("{}{u}", ms / m)))
            .unwrap_or_else(|| format!("{ms}ms")),
        Lit::SizeBytes(b) => [(1 << 40, "TB"), (1 << 30, "GB"), (1 << 20, "MB"), (1 << 10, "KB")]
            .into_iter()
            .find_map(|(m, u)| (*b > 0 && b % m == 0).then(|| format!("{}{u}", b / m)))
            .unwrap_or_else(|| format!("{b}B")),
    }
}

pub(crate) fn fmt_args(args: &[Arg], dotted: &BTreeSet<String>) -> String {
    args.iter()
        .map(|a| match &a.name {
            Some(n) => format!("{n} = {}", fmt_expr(&a.value, dotted)),
            None => fmt_expr(&a.value, dotted),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn fmt_expr(expr: &Expr, dotted: &BTreeSet<String>) -> String {
    match expr {
        Expr::Ident(n, _) => sanitize_ident(n),
        Expr::Field { base, field, .. } => {
            if let Some(p) = expr_path(expr)
                && dotted.contains(&p)
            {
                return sanitize_ident(&p);
            }
            format!("{}.{field}", fmt_expr(base, dotted))
        }
        Expr::Index { base, index, .. } => {
            format!("{}[{}]", fmt_expr(base, dotted), fmt_expr(index, dotted))
        }
        Expr::VersionAt { base, tag, .. } => format!("{}@{tag}", fmt_expr(base, dotted)),
        Expr::Call { callee, args, .. } => {
            format!("{}({})", fmt_expr(callee, dotted), fmt_args(args, dotted))
        }
        Expr::Stream { target, args, .. } => {
            if args.is_empty() {
                format!("stream({})", fmt_expr(target, dotted))
            } else {
                format!("stream({}, {})", fmt_expr(target, dotted), fmt_args(args, dotted))
            }
        }
        Expr::Actor { callee, args, .. } => {
            format!("actor {}({})", fmt_expr(callee, dotted), fmt_args(args, dotted))
        }
        Expr::Loop { body, ret, .. } => {
            let mut lines = vec!["loop {".to_string()];
            for it in body {
                lines.push(fmt_tlane_item(it, None, dotted));
            }
            if let Some(r) = ret {
                lines.push(format!("return {}", fmt_expr(r, dotted)));
            }
            lines.push("}".into());
            lines.join("\n")
        }
        Expr::Sql { params, parts, .. } => {
            let body: String = parts
                .iter()
                .map(|p| match p {
                    SqlPart::Text(t) => t.clone(),
                    SqlPart::Interp(e) => format!("${{{}}}", fmt_expr(e, dotted)),
                })
                .collect();
            if params.is_empty() {
                format!("sql`{body}`")
            } else {
                format!("sql({})`{body}`", fmt_args(params, dotted))
            }
        }
        Expr::TableBlock(tb, _) => fmt_table_block(tb, None, dotted),
        Expr::List(xs, _) => {
            format!("[{}]", xs.iter().map(|x| fmt_expr(x, dotted)).collect::<Vec<_>>().join(", "))
        }
        Expr::Spread(inner, _) => format!("...{}", fmt_expr(inner, dotted)),
        Expr::Tuple(xs, _) => {
            format!("({})", xs.iter().map(|x| fmt_expr(x, dotted)).collect::<Vec<_>>().join(", "))
        }
        Expr::Record(xs, _) => {
            let inner = xs
                .iter()
                .map(|(k, v)| format!("{k}: {}", fmt_expr(v, dotted)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{{ {inner} }}")
        }
        Expr::Lit(l, _) => fmt_lit(l),
        Expr::BinOp { op, lhs, rhs, .. } => {
            let s = match op {
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
            };
            format!("({} {s} {})", fmt_expr(lhs, dotted), fmt_expr(rhs, dotted))
        }
    }
}

pub(crate) fn fmt_table_block(
    tb: &TableBlock,
    keep_cols: Option<&BTreeSet<usize>>,
    dotted: &BTreeSet<String>,
) -> String {
    if tb.base_type.is_none()
        && tb.sources.is_empty()
        && tb.fields.is_empty()
        && tb.columns.is_empty()
        && !tb.inline_rows.is_empty()
    {
        let rows: Vec<String> = tb.inline_rows.iter().map(|r| fmt_expr(r, dotted)).collect();
        return format!("[{}]", rows.join(", "));
    }
    let mut lines = Vec::new();
    let header = match &tb.base_type {
        Some(bt) => format!("{} {{", sanitize_ident(bt)),
        None => "{".into(),
    };
    lines.push(header);
    for src in &tb.sources {
        let s = match &src.key {
            Some(k) => format!("from [key = {}] {}", fmt_expr(k, dotted), fmt_expr(&src.expr, dotted)),
            None => format!("from {}", fmt_expr(&src.expr, dotted)),
        };
        lines.push(s);
    }
    for f in &tb.fields {
        lines.push(format!("{}: {}", f.name, fmt_type_expr(&f.ty)));
    }
    for (ci, col) in tb.columns.iter().enumerate() {
        if keep_cols.is_some_and(|ks| !ks.contains(&ci)) {
            continue;
        }
        lines.push(fmt_col_def(col, dotted));
    }
    if tb.inline_rows.is_empty() {
        lines.push("}".into());
    } else {
        let rows: Vec<String> = tb.inline_rows.iter().map(|r| fmt_expr(r, dotted)).collect();
        lines.push(format!("}} = [{}]", rows.join(", ")));
    }
    lines.join("\n")
}

fn fmt_col_def(col: &ColDef, dotted: &BTreeSet<String>) -> String {
    format!("{} {} {}", fmt_pat(&col.pat), fmt_tier(col.tier), fmt_expr(&col.value, dotted))
}

pub(crate) fn fmt_type_decl(td: &TypeDecl) -> String {
    match &td.body {
        TypeBody::Record(fields) => {
            let mut lines = vec![format!("type {} {{", sanitize_ident(&td.name))];
            for f in fields {
                lines.push(format!("{}: {}", f.name, fmt_type_expr(&f.ty)));
            }
            lines.push("}".into());
            lines.join("\n")
        }
        TypeBody::Union(members) => {
            let ms: Vec<String> = members.iter().map(|m| sanitize_ident(m)).collect();
            format!("type {} = {}", sanitize_ident(&td.name), ms.join(" | "))
        }
    }
}

pub(crate) fn fmt_tlane_item(
    item: &Item,
    keep_cols: Option<&BTreeSet<usize>>,
    dotted: &BTreeSet<String>,
) -> String {
    match item {
        Item::Type(td) => fmt_type_decl(td),
        Item::PyImport { source, items, .. } => {
            let list = items
                .iter()
                .map(|it| match &it.alias {
                    Some(a) => format!("{} as {}", it.name, sanitize_ident(a)),
                    None => it.name.clone(),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("from python({}) import {list}", fmt_str_lit(source))
        }
        Item::OpDecl { name, value, .. } => {
            format!("op {} = {}", sanitize_ident(name), fmt_expr(value, dotted))
        }
        Item::ActorDecl { name, value, .. } => {
            format!("actor {} = {}", sanitize_ident(name), fmt_expr(value, dotted))
        }
        Item::Let { pat, tier, value, .. } => {
            let val = match value {
                Expr::TableBlock(tb, _) => fmt_table_block(tb, keep_cols, dotted),
                other => fmt_expr(other, dotted),
            };
            format!("let {} {} {val}", fmt_pat(pat), fmt_tier(*tier))
        }
        _ => String::new(),
    }
}

pub(crate) fn collect_expr_idents(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Ident(n, _) => {
            out.insert(n.clone());
        }
        Expr::Field { base, .. } => {
            if let Some(p) = expr_path(expr) {
                out.insert(p);
            }
            collect_expr_idents(base, out);
        }
        Expr::Index { base, index, .. } => {
            collect_expr_idents(base, out);
            collect_expr_idents(index, out);
        }
        Expr::VersionAt { base, .. } | Expr::Spread(base, _) => collect_expr_idents(base, out),
        Expr::Call { callee, args, .. } | Expr::Actor { callee, args, .. } => {
            collect_expr_idents(callee, out);
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Expr::Stream { target, args, .. } => {
            collect_expr_idents(target, out);
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Expr::Loop { body, ret, .. } => {
            body.iter().for_each(|it| collect_item_idents(it, None, out));
            if let Some(r) = ret {
                collect_expr_idents(r, out);
            }
        }
        Expr::Sql { params, parts, .. } => {
            params.iter().for_each(|a| collect_expr_idents(&a.value, out));
            for p in parts {
                if let SqlPart::Interp(e) = p {
                    collect_expr_idents(e, out);
                }
            }
        }
        Expr::TableBlock(tb, _) => collect_tb_idents(tb, None, out),
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| collect_expr_idents(x, out)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| collect_expr_idents(v, out)),
        Expr::BinOp { lhs, rhs, .. } => {
            collect_expr_idents(lhs, out);
            collect_expr_idents(rhs, out);
        }
        Expr::Lit(..) => {}
    }
}

pub(crate) fn collect_tb_idents(
    tb: &TableBlock,
    keep_cols: Option<&BTreeSet<usize>>,
    out: &mut BTreeSet<String>,
) {
    for s in &tb.sources {
        collect_expr_idents(&s.expr, out);
        if let Some(k) = &s.key {
            collect_expr_idents(k, out);
        }
    }
    tb.inline_rows.iter().for_each(|r| collect_expr_idents(r, out));
    for (ci, c) in tb.columns.iter().enumerate() {
        if keep_cols.is_some_and(|ks| !ks.contains(&ci)) {
            continue;
        }
        collect_expr_idents(&c.value, out);
    }
}

pub(crate) fn collect_item_idents(
    item: &Item,
    keep_cols: Option<&BTreeSet<usize>>,
    out: &mut BTreeSet<String>,
) {
    match item {
        Item::OpDecl { value, .. } | Item::ActorDecl { value, .. } => collect_expr_idents(value, out),
        Item::Let { value: Expr::TableBlock(tb, _), .. } => collect_tb_idents(tb, keep_cols, out),
        Item::Let { value, .. } => collect_expr_idents(value, out),
        Item::Tune { targets, args, .. } => {
            targets.iter().for_each(|t| collect_expr_idents(t, out));
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Item::Storage { target, args, .. } => {
            collect_expr_idents(target, out);
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Item::Worker { args, .. } | Item::Run { args, .. } | Item::Project { args, .. } => {
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        _ => {}
    }
}

pub(crate) fn collect_type_expr_names(ty: &TypeExpr, out: &mut BTreeSet<String>) {
    match ty {
        TypeExpr::Named(n) => {
            out.insert(n.clone());
        }
        TypeExpr::List(t) | TypeExpr::Optional(t) => collect_type_expr_names(t, out),
        TypeExpr::Dict(k, v) => {
            collect_type_expr_names(k, out);
            collect_type_expr_names(v, out);
        }
    }
}

pub(crate) fn collect_pat_types(pat: &Pattern, out: &mut BTreeSet<String>) {
    match pat {
        Pattern::Typed { ty, .. } => collect_type_expr_names(ty, out),
        Pattern::Tuple(ps, _) => ps.iter().for_each(|p| collect_pat_types(p, out)),
        Pattern::Ident(..) => {}
    }
}

pub(crate) fn collect_type_names_from_str(s: &str, out: &mut BTreeSet<String>) {
    for tok in s.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if !tok.is_empty() && tok.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
            out.insert(tok.to_owned());
        }
    }
}
