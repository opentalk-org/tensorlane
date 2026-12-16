//! LSP language features for `.tlane`: semantic tokens, inlay hints, completion,
//! quick-fix code actions, and canonical formatting.

use crate::ast::{Arg, Expr, Item, Pattern, Span, SqlPart};
use crate::lexer::{TokenKind, lex};
use crate::lsp::{DocState, offset_to_pos, pos_to_offset};
use crate::plan::callee_name;
use serde_json::{Value, json};
use std::collections::HashMap;

// Token types: 0=function 1=class 2=property 3=variable 4=type 5=operator 6=keyword 7=parameter 8=namespace
// Modifiers:   1=declaration 2=readonly
const BUILTINS: &[&str] = &["str", "int", "float", "bool", "bytes", "json", "any", "list", "dict"];
const KEYWORDS: &[&str] = &[
    "project", "vars", "from", "import", "as", "let", "op", "fn", "return", "loop", "actor", "sql", "stream",
    "tune", "storage", "worker", "run", "true", "false", "none",
];

type SemTok = (u32, u32, u32, u32, u32);
type SymMap = HashMap<String, (u32, u32)>;

fn is_class_expr(e: &Expr) -> bool {
    matches!(e, Expr::TableBlock(..) | Expr::Sql { .. } | Expr::Actor { .. } | Expr::Loop { .. })
}

/// Emit AST-driven LSP semantic tokens (`data` delta-encoded array).
pub(crate) fn semantic_tokens(doc: &DocState) -> Value {
    let syms = build_syms(doc);
    let mut toks: Vec<SemTok> = Vec::new();
    doc.ast.iter().flat_map(|a| &a.items).for_each(|it| item_toks(&doc.text, it, &syms, &mut toks));
    for t in lex(&doc.text).into_iter().flatten() {
        let kind = match t.kind {
            TokenKind::TildeEq | TokenKind::DollarEq | TokenKind::DollarTildeEq => 6,
            TokenKind::Plus | TokenKind::Minus | TokenKind::Star | TokenKind::Slash => 5,
            _ => continue,
        };
        push_range(&doc.text, t.span.start, t.span.end, kind, 0, &mut toks);
    }
    toks.sort_by_key(|t| (t.0, t.1, t.3));
    toks.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    let (mut data, mut pl, mut pc) = (Vec::with_capacity(toks.len() * 5), 0u32, 0u32);
    for (l, c, len, k, m) in toks {
        let dl = l - pl;
        data.extend_from_slice(&[dl, if dl == 0 { c - pc } else { c }, len, k, m]);
        (pl, pc) = (l, c);
    }
    json!({ "data": data })
}

fn build_syms(doc: &DocState) -> SymMap {
    let mut m: SymMap = BUILTINS.iter().map(|&t| (t.into(), (4, 0))).collect();
    m.insert("Batch".into(), (0, 0));
    if let Some(r) = &doc.report {
        for n in r.tables.keys().chain(&r.views).chain(&r.actors).chain(&r.loops).chain(&r.splits) {
            m.insert(n.clone(), (1, 0));
        }
        r.records.keys().for_each(|n| _ = m.insert(n.clone(), (4, 0)));
        r.values.iter().for_each(|n| _ = m.insert(n.clone(), (3, 2)));
        for (n, o) in &r.ops {
            let role = if o.symbol.is_record() {
                (4, 0)
            } else if matches!(o.symbol, crate::pyast::PySymbol::Class(_)) {
                (1, 0)
            } else {
                (0, 0)
            };
            m.insert(n.clone(), role);
        }
    }
    for item in doc.ast.iter().flat_map(|a| &a.items) {
        match item {
            Item::PyImport { items, .. } => {
                items.iter().for_each(|i| _ = m.entry(i.local_name().into()).or_insert((0, 0)));
            }
            Item::ModImport { alias: Some(a), .. } => _ = m.insert(a.clone(), (8, 0)),
            Item::Fn { name, .. } | Item::OpDecl { name, .. } => _ = m.insert(name.clone(), (0, 0)),
            Item::ActorDecl { name, .. } => _ = m.insert(name.clone(), (1, 0)),
            Item::Let { pat, value, .. } => {
                let role = if is_class_expr(value) { (1, 0) } else { (3, 2) };
                pat.bound_names().into_iter().for_each(|n| _ = m.entry(n.into()).or_insert(role));
            }
            _ => {}
        }
    }
    m
}

fn item_toks(src: &str, item: &Item, syms: &SymMap, out: &mut Vec<SemTok>) {
    match item {
        Item::Project { args, .. } | Item::Worker { args, .. } | Item::Run { args, .. } => {
            arg_toks(src, args, syms, out);
        }
        Item::PyImport { items, .. } => {
            for it in items {
                let k = syms.get(it.local_name()).map_or(0, |r| r.0);
                push_in(src, it.span, &it.name, k, 1, out);
                it.alias.iter().for_each(|a| push_end(src, it.span, a, k, 1, out));
            }
        }
        Item::ModImport { alias: Some(a), span, .. } => push_end(src, *span, a, 8, 1, out),
        Item::Let { pat, value, .. } => {
            let (k, m) = if is_class_expr(value) { (1, 1) } else { (3, 3) };
            pat_toks(src, pat, k, m, out);
            expr_toks(src, value, syms, out);
        }
        Item::Fn { name, params, body, ret, span } => {
            push_in(src, *span, name, 0, 1, out);
            params.iter().for_each(|p| push_in(src, *span, p, 7, 1, out));
            body.iter().for_each(|b| item_toks(src, b, syms, out));
            ret.iter().for_each(|r| expr_toks(src, r, syms, out));
        }
        Item::Tune { targets, args, .. } => {
            targets.iter().for_each(|t| expr_toks(src, t, syms, out));
            arg_toks(src, args, syms, out);
        }
        Item::Storage { target, args, .. } => {
            expr_toks(src, target, syms, out);
            arg_toks(src, args, syms, out);
        }
        Item::OpDecl { name, value, span } | Item::ActorDecl { name, value, span } => {
            let k = if matches!(item, Item::OpDecl { .. }) { 0 } else { 1 };
            push_in(src, *span, name, k, 1, out);
            expr_toks(src, value, syms, out);
        }
        Item::Type(td) => {
            push_in(src, td.span, &td.name, 4, 1, out);
            match &td.body {
                crate::ast::TypeBody::Record(fs) => {
                    for f in fs {
                        push_range(src, f.span.start, f.span.start + f.name.len(), 2, 1, out);
                        push_types(src, f.span.start + f.name.len(), f.span.end, out);
                    }
                }
                crate::ast::TypeBody::Union(vs) => {
                    vs.iter().for_each(|v| push_in(src, td.span, v, 4, 0, out));
                }
            }
        }
        Item::Namespace { name, span } => push_end(src, *span, name, 8, 1, out),
        Item::ModImport { alias: None, .. } | Item::Vars { .. } => {}
    }
}

fn pat_toks(src: &str, pat: &Pattern, k: u32, m: u32, out: &mut Vec<SemTok>) {
    match pat {
        Pattern::Ident(n, sp) => push_range(src, sp.start, sp.start + n.len(), k, m, out),
        Pattern::Typed { name, span, .. } => {
            push_range(src, span.start, span.start + name.len(), k, m, out);
            push_types(src, span.start + name.len(), span.end, out);
        }
        Pattern::Tuple(ps, _) => ps.iter().for_each(|p| pat_toks(src, p, k, m, out)),
    }
}

fn arg_toks(src: &str, args: &[Arg], syms: &SymMap, out: &mut Vec<SemTok>) {
    for a in args {
        a.name.iter().for_each(|k| push_range(src, a.span.start, a.span.start + k.len(), 7, 0, out));
        expr_toks(src, &a.value, syms, out);
    }
}

fn expr_toks(src: &str, expr: &Expr, syms: &SymMap, out: &mut Vec<SemTok>) {
    match expr {
        Expr::Ident(n, sp) => {
            let (k, m) = syms.get(n).copied().unwrap_or((3, 2));
            push_range(src, sp.start, sp.end, k, m, out);
        }
        Expr::Field { base, field, span } => {
            expr_toks(src, base, syms, out);
            push_end(src, *span, field, 2, 0, out);
        }
        Expr::Index { base: a, index: b, .. } | Expr::BinOp { lhs: a, rhs: b, .. } => {
            expr_toks(src, a, syms, out);
            expr_toks(src, b, syms, out);
        }
        Expr::VersionAt { base, .. } => expr_toks(src, base, syms, out),
        Expr::Call { callee: c, args, .. }
        | Expr::Actor { callee: c, args, .. }
        | Expr::Stream { target: c, args, .. } => {
            expr_toks(src, c, syms, out);
            arg_toks(src, args, syms, out);
        }
        Expr::Sql { params, parts, .. } => {
            arg_toks(src, params, syms, out);
            for p in parts {
                if let SqlPart::Interp(e) = p {
                    expr_toks(src, e, syms, out);
                }
            }
        }
        Expr::TableBlock(tb, _) => {
            for s in &tb.sources {
                s.key.iter().for_each(|k| expr_toks(src, k, syms, out));
                expr_toks(src, &s.expr, syms, out);
            }
            for f in &tb.fields {
                push_range(src, f.span.start, f.span.start + f.name.len(), 2, 1, out);
                push_types(src, f.span.start + f.name.len(), f.span.end, out);
            }
            for c in &tb.columns {
                pat_toks(src, &c.pat, 2, 1, out);
                expr_toks(src, &c.value, syms, out);
            }
            tb.inline_rows.iter().for_each(|r| expr_toks(src, r, syms, out));
        }
        Expr::Spread(inner, _) => expr_toks(src, inner, syms, out),
        Expr::Loop { body, ret, .. } => {
            body.iter().for_each(|b| item_toks(src, b, syms, out));
            ret.iter().for_each(|r| expr_toks(src, r, syms, out));
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| expr_toks(src, x, syms, out)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| expr_toks(src, v, syms, out)),
        Expr::Lit(_, _) => {}
    }
}

/// Emit inferred column and call return-type inlay hints from `CheckReport`.
pub(crate) fn inlay_hints(doc: &DocState) -> Value {
    let (Some(ast), Some(rep)) = (&doc.ast, &doc.report) else { return json!([]) };
    let mut hints = Vec::new();
    let hint = |end: usize, ty: &str| {
        let (l, c) = offset_to_pos(&doc.text, end);
        json!({ "position": { "line": l, "character": c }, "label": format!(": {ty}"), "kind": 1, "paddingLeft": false, "paddingRight": true })
    };
    for item in &ast.items {
        let Item::Let { pat, value, .. } = item else { continue };
        match value {
            Expr::TableBlock(tb, _) => {
                let Some(s) = pat.bound_names().first().and_then(|t| rep.tables.get(*t)) else { continue };
                for col in &tb.columns {
                    if let Pattern::Ident(c, sp) = &col.pat
                        && let Some(ty) = s.columns.get(c).filter(|t| t.as_str() != "any")
                    {
                        hints.push(hint(sp.end, ty));
                    }
                }
            }
            Expr::Call { callee, .. } => {
                if let Pattern::Ident(_, sp) = pat
                    && let Some(ret) = callee_name(callee)
                        .and_then(|n| rep.ops.get(n)?.symbol.return_type())
                        .filter(|t| *t != "any")
                {
                    hints.push(hint(sp.end, ret));
                }
            }
            _ => {}
        }
    }
    Value::Array(hints)
}

/// Provide completions for `table.` columns, record fields, `tune`/`worker`/`Batch`/`run` options, and keywords.
pub(crate) fn completions(doc: &DocState, line: u32, ch: u32) -> Value {
    let prefix = &doc.text[..pos_to_offset(&doc.text, line, ch)];
    let mut items = Vec::new();
    let ci = |l: &str, k: u32, d: &str, ins: &str| json!({ "label": l, "kind": k, "detail": d, "insertText": ins });
    let dotted = prefix.rsplit('\n').next().unwrap_or(prefix).rsplit_once('.');
    if let Some((before_dot, _)) =
        dotted.filter(|(_, after)| after.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    {
        let chain = &before_dot[before_dot
            .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.')
            .map_or(0, |p| p + 1)..];
        if let Some(rep) = &doc.report {
            if let Some(tbl) = rep.tables.get(chain) {
                items.extend(
                    tbl.columns.iter().filter(|(k, _)| !k.starts_with('_')).map(|(c, t)| ci(c, 5, t, c)),
                );
            } else if let Some((t, c)) = chain.split_once('.')
                && let Some(fs) =
                    rep.tables.get(t).and_then(|s| s.columns.get(c)).and_then(|ty| rep.records.get(ty.trim()))
            {
                items.extend(fs.iter().map(|f| ci(&f.name, 5, &f.annotation, &f.name)));
            } else if let Some(fs) = rep.records.get(chain) {
                items.extend(fs.iter().map(|f| ci(&f.name, 5, &f.annotation, &f.name)));
            }
        }
        return Value::Array(items);
    }
    if let Some(opts) = enclosing_options(prefix) {
        items.extend(opts.iter().map(|&o| ci(o, 10, "option", &format!("{o} = "))));
    }
    items.extend(KEYWORDS.iter().map(|&kw| ci(kw, 14, "keyword", kw)));
    if let Some(rep) = &doc.report {
        items.extend(rep.tables.keys().map(|t| ci(t, 7, "table", t)));
        items.extend(rep.ops.keys().map(|o| ci(o, 3, "op", o)));
    }
    Value::Array(items)
}

fn enclosing_options(prefix: &str) -> Option<&'static [&'static str]> {
    let (mut depth, bytes) = (0i32, prefix.as_bytes());
    for i in (0..bytes.len()).rev() {
        match bytes[i] {
            b')' => depth += 1,
            b'(' if depth > 0 => depth -= 1,
            b'(' => {
                let s = prefix[..i].trim_end();
                let name =
                    &s[s.rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_').map_or(0, |p| p + 1)..];
                return Some(match clause_keyword(s).unwrap_or(name) {
                    "tune" => &["batch", "concurrency", "timeout", "retries", "profile", "cache"],
                    "worker" => &["ops", "vram", "ram", "cpu", "count", "hosts"],
                    "Batch" => &["max_items", "max_cost", "cost", "wait"],
                    "run" => &["description", "keep", "refresh", "limit", "follow", "tag"],
                    "storage" => &["cache", "disk", "index", "store", "doc", "fallback"],
                    "stream" => &["by"],
                    "project" => &["store", "fallback"],
                    _ => return None,
                });
            }
            _ => {}
        }
    }
    None
}

/// `tune embed`, `storage clips.mos`, `tune [a, b]`, `worker gpu`, `run prep`: the clause keyword
/// when `s`, the text before an argument list's `(`, is such a clause head and its target alone.
fn clause_keyword(s: &str) -> Option<&str> {
    let line = s[s.rfind('\n').map_or(0, |p| p + 1)..].trim_start();
    let (kw, target) = line.split_once(char::is_whitespace)?;
    let is_target =
        |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '*' | '[' | ']' | ',' | ' ');
    (matches!(kw, "tune" | "worker" | "run" | "storage") && target.chars().all(is_target)).then_some(kw)
}

/// Emit Quick Fix code actions for `untyped 'dict'` and missing `stream(...)` diagnostics.
pub(crate) fn code_actions(doc: &DocState, params: &Value) -> Value {
    let mut actions = Vec::new();
    let qf = |title: &str, diag: &Value, range: Value, new_text: &str| json!({ "title": title, "kind": "quickfix", "diagnostics": [diag], "edit": { "changes": { &doc.uri: [{ "range": range, "newText": new_text }] } } });
    for diag in params.pointer("/context/diagnostics").and_then(Value::as_array).into_iter().flatten() {
        let msg = diag.get("message").and_then(Value::as_str).unwrap_or("");
        let Some(range) = diag.get("range") else { continue };
        let g = |p| range.pointer(p).and_then(Value::as_u64).unwrap_or(0) as u32;
        let (s_off, e_off) = (
            pos_to_offset(&doc.text, g("/start/line"), g("/start/character")),
            pos_to_offset(&doc.text, g("/end/line"), g("/end/character")),
        );
        if (msg.contains("untyped 'dict'") || msg.contains("untyped dict"))
            && let Some(rel) = doc.text[s_off.min(doc.text.len())..e_off.min(doc.text.len())].find("dict")
        {
            let ((sl, sc), (el, ec)) =
                (offset_to_pos(&doc.text, s_off + rel), offset_to_pos(&doc.text, s_off + rel + 4));
            let r =
                json!({ "start": { "line": sl, "character": sc }, "end": { "line": el, "character": ec } });
            actions.push(qf("Replace 'dict' with 'json'", diag, r, "json"));
        }
        if msg.contains("stream(...)") && s_off < e_off && e_off <= doc.text.len() {
            let raw = &doc.text[s_off..e_off];
            let wrapped = match raw.split_once('=') {
                Some((k, v)) if !k.contains('(') => format!("{} = stream({})", k.trim_end(), v.trim()),
                _ => format!("stream({raw})"),
            };
            actions.push(qf("Wrap argument in stream(...)", diag, range.clone(), &wrapped));
        }
    }
    Value::Array(actions)
}

/// Canonical `.tlane`/`.trun` + embedded SQL formatter (shared with `fg fmt`).
pub(crate) fn format_document(doc: &DocState) -> Value {
    let out = crate::fmt::format_source(&doc.text);
    let (el, ec) = offset_to_pos(&doc.text, doc.text.len());
    json!([{ "range": { "start": { "line": 0, "character": 0 }, "end": { "line": el, "character": ec } }, "newText": out }])
}

fn push_range(src: &str, start: usize, end: usize, k: u32, m: u32, out: &mut Vec<SemTok>) {
    if start < end && end <= src.len() && !src[start..end].contains('\n') {
        let ((l, c), len) = (offset_to_pos(src, start), src[start..end].encode_utf16().count() as u32);
        if len > 0 {
            out.push((l, c, len, k, m));
        }
    }
}
fn push_in(src: &str, sp: Span, name: &str, k: u32, m: u32, out: &mut Vec<SemTok>) {
    if let Some(r) = src.get(sp.start..sp.end).and_then(|s| s.find(name)) {
        push_range(src, sp.start + r, sp.start + r + name.len(), k, m, out);
    }
}
fn push_end(src: &str, sp: Span, name: &str, k: u32, m: u32, out: &mut Vec<SemTok>) {
    if sp.end >= sp.start + name.len() {
        push_range(src, sp.end - name.len(), sp.end, k, m, out);
    }
}
fn push_types(src: &str, start: usize, end: usize, out: &mut Vec<SemTok>) {
    let Some(slice) = src.get(start..end) else { return };
    for part in slice.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if part.as_bytes().first().is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') {
            let off = part.as_ptr() as usize - src.as_ptr() as usize;
            push_range(src, off, off + part.len(), 4, 0, out);
        }
    }
}
