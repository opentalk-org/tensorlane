//! Unused parameter/binding lints, Python source scanning, and identifier collectors.

use crate::ast::{Expr, Item, Pattern, SqlPart, Tier, TypeBody, TypeExpr};
use crate::check::{Checker, Diag};
use crate::resolve::Resolved;
use std::collections::BTreeSet;
use std::path::Path;

impl Checker {
    pub(crate) fn check_unused_data_lint(&mut self, resolved: &Resolved) {
        let mut warned_unused = BTreeSet::new();
        for (op, _args, call_span) in std::mem::take(&mut self.called_ops) {
            let Some(func) = op.symbol.as_callable() else { continue };
            let clean_body = strip_py_comments_and_strings(&py_func_body(&func.source));
            let false = clean_body.trim() == "..." else { continue };
            for pname in func.params.iter().map(|p| p.name.trim_start_matches('*')) {
                if !pname.is_empty()
                    && !matches!(pname, "self" | "cls")
                    && !pname.starts_with('_')
                    && !ident_used_in_py(&clean_body, pname)
                    && warned_unused.insert((op.local_name.clone(), pname.to_string()))
                {
                    self.warn(
                        call_span,
                        format!(
                            "unused parameter '{pname}' in op '{}' — prefix with '_' if intentional",
                            op.local_name
                        ),
                    );
                }
            }
        }
        check_unused_tlane_bindings(resolved, &mut self.report.warnings);
    }
}

fn py_func_body(source: &str) -> String {
    let (mut in_header, mut past_header, mut depth, mut out) = (false, false, 0i32, String::new());
    for line in source.lines() {
        if past_header {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        if !in_header {
            let t = line.trim_start();
            let true = (t.starts_with("def ") || t.starts_with("async def ")) else { continue };
            in_header = true;
        }
        let (mut q, mut esc) = (0u8, false);
        for (idx, ch) in line.char_indices() {
            if q != 0 {
                (esc, q) = match (esc, ch) {
                    (true, _) => (false, q),
                    (false, '\\') => (true, q),
                    (false, c) if c.is_ascii() && c as u8 == q => (false, 0),
                    _ => (false, q),
                };
                continue;
            }
            match ch {
                '#' => break,
                '\'' | '"' => q = ch as u8,
                ':' if depth == 0 => {
                    past_header = true;
                    out.push_str(&line[idx + 1..]);
                    out.push('\n');
                    break;
                }
                _ => depth += crate::dag::brace_delta(ch),
            }
        }
    }
    out
}

pub(crate) fn strip_py_comments_and_strings(src: &str) -> String {
    let (b, mut out, mut i) = (src.as_bytes(), String::with_capacity(src.len()), 0);
    while i < b.len() {
        if b[i] == b'#' {
            i = b[i..].iter().position(|&c| c == b'\n').map_or(b.len(), |k| i + k);
            continue;
        }
        if b[i] == b'\'' || b[i] == b'"' {
            let (is_f, q) = (has_f_prefix(b, i), b[i]);
            let n = if b[i..].starts_with(&[q, q, q]) { 3 } else { 1 };
            i += n;
            out.push(' ');
            let mut brace = 0usize;
            while i < b.len() {
                if b[i] == b'\\' {
                    i += 1;
                    if i < b.len() {
                        i += src[i..].chars().next().map_or(1, char::len_utf8);
                    }
                    continue;
                }
                if b[i..].starts_with(&[q; 3][..n]) {
                    i += n;
                    break;
                }
                if is_f && b[i] == b'{' {
                    if b.get(i + 1) == Some(&b'{') {
                        i += 2;
                    } else {
                        brace += 1;
                        out.push(' ');
                        i += 1;
                    }
                    continue;
                }
                if is_f && b[i] == b'}' && brace > 0 {
                    brace -= 1;
                    out.push(' ');
                    i += 1;
                    continue;
                }
                let ch = src[i..].chars().next().unwrap();
                if (is_f && brace > 0) || ch == '\n' {
                    out.push(ch);
                }
                i += ch.len_utf8();
            }
            out.push(' ');
            continue;
        }
        let ch = src[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn has_f_prefix(b: &[u8], quote_pos: usize) -> bool {
    let s = (0..quote_pos).rev().take_while(|&i| b[i].is_ascii_alphabetic()).last().unwrap_or(quote_pos);
    let pref = &b[s..quote_pos];
    !pref.is_empty()
        && pref.len() <= 2
        && (s == 0 || (!b[s - 1].is_ascii_alphanumeric() && b[s - 1] != b'_'))
        && pref.iter().all(|c| matches!(c.to_ascii_lowercase(), b'f' | b'r' | b'b' | b'u'))
        && pref.iter().any(|c| c.eq_ignore_ascii_case(&b'f'))
}

fn ident_used_in_py(clean_body: &str, ident: &str) -> bool {
    let (b, mut i) = (clean_body.as_bytes(), 0);
    while i < b.len() {
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            if !(s > 0 && b[s - 1] == b'.') && &clean_body[s..i] == ident {
                return true;
            }
        } else {
            i += clean_body[i..].chars().next().map_or(1, char::len_utf8);
        }
    }
    false
}

fn is_imported_module(entry: &Path) -> bool {
    if entry.extension().and_then(|e| e.to_str()) != Some("tlane") {
        return false;
    }
    let (Some(file_name), Some(dir)) = (entry.file_name().and_then(|n| n.to_str()), entry.parent()) else {
        return false;
    };
    let mut dirs = vec![dir.to_path_buf()];
    if let Ok(rd) = std::fs::read_dir(dir) {
        dirs.extend(
            rd.flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.is_dir()
                        && p.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
                            !n.starts_with('.') && !matches!(n, "target" | "node_modules" | "__pycache__")
                        })
                })
                .take(64),
        );
    }
    dirs.into_iter().filter_map(|d| std::fs::read_dir(d).ok()).flatten().flatten().any(|e| {
        let p = e.path();
        p != entry
            && matches!(p.extension().and_then(|x| x.to_str()), Some("tlane" | "trun"))
            && std::fs::read_to_string(&p).is_ok_and(|src| {
                src.lines().any(|l| l.trim_start().starts_with("import ") && l.contains(file_name))
            })
    })
}

fn check_unused_tlane_bindings(resolved: &Resolved, warnings: &mut Vec<Diag>) {
    let mut used = resolved.fn_referenced.clone();
    collect_used_idents(&resolved.items, &mut used);
    let has_entry = !resolved.entry.as_os_str().is_empty();
    let exported_module = has_entry && is_imported_module(&resolved.entry);
    let imported: BTreeSet<&str> = resolved
        .origins
        .iter()
        .filter(|(_, o)| has_entry && o.file != resolved.entry)
        .map(|(k, _)| k.as_str())
        .collect();
    for item in &resolved.items {
        match item {
            Item::PyImport { items: syms, .. } => warnings.extend(
                syms.iter()
                    .filter(|s| !s.local_name().starts_with('_') && !used.contains(s.local_name()))
                    .map(|s| Diag {
                        span: s.span,
                        message: format!("unused python import '{}'", s.local_name()),
                    }),
            ),
            Item::Let { pat, tier: Tier::Ephemeral, .. } if !exported_module => warnings.extend(
                pat.bound_names()
                    .into_iter()
                    .filter(|n| !n.starts_with('_') && !used.contains(*n) && !imported.contains(n))
                    .map(|n| Diag {
                        span: pat.span(),
                        message: format!("unused ephemeral binding '{n}' — prefix with '_' if intentional"),
                    }),
            ),
            _ => {}
        }
    }
}

pub(crate) fn collect_used_idents(items: &[Item], out: &mut BTreeSet<String>) {
    for item in items {
        match item {
            Item::Let { pat, value, .. } => (collect_pat_types(pat, out), collect_expr_idents(value, out)).0,
            Item::OpDecl { value, .. } | Item::ActorDecl { value, .. } => collect_expr_idents(value, out),
            Item::Fn { body, ret, .. } => {
                collect_used_idents(body, out);
                ret.iter().for_each(|r| collect_expr_idents(r, out));
            }
            Item::Tune { targets, args, .. } => {
                targets.iter().for_each(|e| collect_expr_idents(e, out));
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Storage { target, args, .. } => {
                collect_expr_idents(target, out);
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Run { args, .. } | Item::Project { args, .. } | Item::Worker { args, .. } => {
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Type(td) => match &td.body {
                TypeBody::Record(fs) => fs.iter().for_each(|f| collect_type_idents(&f.ty, out)),
                TypeBody::Union(vs) => out.extend(vs.iter().cloned()),
            },
            _ => {}
        }
    }
}

fn collect_pat_types(pat: &Pattern, out: &mut BTreeSet<String>) {
    match pat {
        Pattern::Typed { ty, .. } => collect_type_idents(ty, out),
        Pattern::Tuple(ps, _) => ps.iter().for_each(|p| collect_pat_types(p, out)),
        Pattern::Ident(..) => {}
    }
}

fn collect_type_idents(ty: &TypeExpr, out: &mut BTreeSet<String>) {
    match ty {
        TypeExpr::Named(n) => {
            out.insert(n.clone());
            if let Some((_, tail)) = n.rsplit_once('.') {
                out.insert(tail.to_string());
            }
        }
        TypeExpr::List(i) | TypeExpr::Optional(i) => collect_type_idents(i, out),
        TypeExpr::Dict(k, v) => (collect_type_idents(k, out), collect_type_idents(v, out)).0,
    }
}

pub(crate) fn collect_expr_idents(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Ident(n, _) => _ = out.insert(n.clone()),
        Expr::Field { base: a, .. } | Expr::VersionAt { base: a, .. } | Expr::Spread(a, _) => {
            collect_expr_idents(a, out)
        }
        Expr::Index { base: a, index: b, .. } | Expr::BinOp { lhs: a, rhs: b, .. } => {
            (collect_expr_idents(a, out), collect_expr_idents(b, out)).0
        }
        Expr::Call { callee: a, args, .. }
        | Expr::Actor { callee: a, args, .. }
        | Expr::Stream { target: a, args, .. } => {
            collect_expr_idents(a, out);
            args.iter().for_each(|x| collect_expr_idents(&x.value, out));
        }
        Expr::Loop { body, ret, .. } => {
            collect_used_idents(body, out);
            ret.iter().for_each(|r| collect_expr_idents(r, out));
        }
        Expr::Sql { params, parts, .. } => {
            params.iter().for_each(|a| collect_expr_idents(&a.value, out));
            for p in parts {
                if let SqlPart::Interp(e) = p {
                    collect_expr_idents(e, out);
                }
            }
        }
        Expr::TableBlock(tb, _) => {
            out.extend(tb.base_type.iter().cloned());
            for s in &tb.sources {
                s.key.iter().for_each(|k| collect_expr_idents(k, out));
                collect_expr_idents(&s.expr, out);
            }
            tb.fields.iter().for_each(|f| collect_type_idents(&f.ty, out));
            tb.columns
                .iter()
                .for_each(|c| (collect_pat_types(&c.pat, out), collect_expr_idents(&c.value, out)).0);
            tb.inline_rows.iter().for_each(|r| collect_expr_idents(r, out));
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| collect_expr_idents(x, out)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| collect_expr_idents(v, out)),
        Expr::Lit(..) => {}
    }
}
