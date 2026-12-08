//! LSP document analysis, hover, and go-to-definition handlers for `.tlane` documents.

use crate::ast::{Expr, Item, Pattern, Span};
use crate::check::{Diag, check_partial};
use crate::lsp::{DocState, pos_to_offset, span_to_range, uri_to_path};
use crate::parser::{ParseError, parse};
use crate::pyast::resolve_py_source;
use crate::resolve::{load_project_with_overrides, resolve_file};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;

pub(crate) fn analyze_doc(
    uri: String,
    text: String,
    overrides: &HashMap<PathBuf, String>,
    strict: bool,
) -> DocState {
    let mut doc = DocState { path: uri_to_path(&uri), uri, text, ast: None, report: None, diags: Vec::new() };
    let file = match parse(&doc.text) {
        Ok(f) => f,
        Err(ParseError::Lex(e)) => {
            doc.diags.push(make_diag(&doc.text, e.span, e.msg));
            return doc;
        }
        Err(ParseError::Syntax { span, msg, .. }) => {
            doc.diags.push(make_diag(&doc.text, span, msg));
            return doc;
        }
    };
    doc.ast = Some(file.clone());
    let resolved = match &doc.path {
        Some(p) if p.exists() => match load_project_with_overrides(p, overrides) {
            Ok(r) => r,
            Err(e) => {
                doc.diags.push(make_diag(&doc.text, Span::new(1, 1, 0, 0), e.to_string()));
                return doc;
            }
        },
        _ => match resolve_file(file) {
            Ok(mut r) => {
                if let Some(p) = &doc.path {
                    r.entry = p.clone();
                }
                r
            }
            Err(e) => {
                doc.diags.push(make_diag(&doc.text, Span::new(1, 1, 0, 0), e.to_string()));
                return doc;
            }
        },
    };
    let (rep, errs) = check_partial(&resolved, strict);
    let mut diags: Vec<Value> = errs
        .into_iter()
        .map(|Diag { span, message }| make_diag_with_severity(&doc.text, span, message, 1))
        .collect();
    diags.extend(
        rep.warnings
            .iter()
            .map(|Diag { span, message }| make_diag_with_severity(&doc.text, *span, message.clone(), 2)),
    );
    doc.report = Some(rep);
    doc.diags = diags;
    doc
}

fn make_diag(text: &str, span: Span, message: String) -> Value {
    make_diag_with_severity(text, span, message, 1)
}

fn make_diag_with_severity(text: &str, span: Span, message: String, severity: u8) -> Value {
    json!({ "range": span_to_range(text, span), "severity": severity, "source": "fg-lane", "message": message })
}

pub(crate) fn hover(doc: &DocState, line: u32, ch: u32) -> Value {
    let Some(rep) = &doc.report else { return Value::Null };
    let (prefix, word) = word_at(&doc.text, line, ch);
    if word.is_empty() {
        return Value::Null;
    }
    let body = if let Some(base) = prefix.strip_suffix('.').filter(|b| rep.tables.contains_key(*b)) {
        rep.tables[base].columns.get(&word).map(|ty| format!("```tlane\n{base}.{word}: {ty}\n```"))
    } else if let Some(op) = rep.ops.get(&word) {
        let ps: Vec<String> = op
            .symbol
            .params()
            .iter()
            .map(|p| p.annotation.as_ref().map_or_else(|| p.name.clone(), |a| format!("{}: {a}", p.name)))
            .collect();
        let ret = op.symbol.return_type().map(|r| format!(" -> {r}")).unwrap_or_default();
        let extra = op
            .symbol
            .as_callable()
            .and_then(|f| f.doc.as_deref())
            .map_or(String::new(), |d| format!("\n\n{d}"));
        Some(format!(
            "```python\ndef {}({}){ret}\n```\nfrom `{}`{extra}",
            op.py_name,
            ps.join(", "),
            op.source
        ))
    } else if let Some(tbl) = rep.tables.get(&word) {
        let kind = if rep.views.contains(&word) { "view" } else { "table" };
        let sys = ["_pos", "_job", "_parent", "_call", "_source"];
        let mut fields: Vec<(&String, &String, Option<&String>)> = tbl
            .columns
            .iter()
            .filter(|(k, _)| !sys.contains(&k.as_str()))
            .map(|(k, v)| (k, v, tbl.col_ops.get(k)))
            .collect();
        fields.sort_by_key(|(k, _, op)| {
            let bucket = if *k == "_id" {
                0
            } else if op.is_none_or(|s| s.starts_with("<- ")) {
                1
            } else {
                2
            };
            (bucket, (*k).clone())
        });
        let max_decl = fields.iter().map(|(k, v, _)| k.len() + 2 + v.len()).max().unwrap_or(10).min(40);
        let body: Vec<String> = fields
            .into_iter()
            .map(|(k, v, op)| match op {
                Some(o) => {
                    let decl = format!("{k}: {v}");
                    let pad = " ".repeat(max_decl.saturating_sub(decl.len()) + 2);
                    format!("  {decl};{pad}// {o}")
                }
                None => format!("  {k}: {v};"),
            })
            .collect();
        Some(format!(
            "**{kind}** `{word}`\n\n```typescript\ninterface {word} {{\n{}\n}}\n```",
            body.join("\n")
        ))
    } else if let Some(fs) = rep.records.get(&word) {
        let rows: Vec<_> = fs.iter().map(|f| format!("  {}: {};", f.name, f.annotation)).collect();
        Some(format!("**type** `{word}`\n\n```typescript\ninterface {word} {{\n{}\n}}\n```", rows.join("\n")))
    } else {
        [("view", &rep.views), ("actor", &rep.actors), ("loop", &rep.loops), ("value", &rep.values)]
            .into_iter()
            .find_map(|(k, s)| s.contains(&word).then(|| format!("`{k} {word}`")))
    };
    body.map(|v| json!({ "contents": { "kind": "markdown", "value": v } })).unwrap_or(Value::Null)
}

pub(crate) fn definition(doc: &DocState, line: u32, ch: u32) -> Value {
    let (_, word) = word_at(&doc.text, line, ch);
    if word.is_empty() {
        return Value::Null;
    }
    if let (Some(rep), Some(path)) = (&doc.report, &doc.path)
        && let Some(op) = rep.ops.get(&word)
        && let Some(base) = path.parent()
        && let Ok(py_path) = resolve_py_source(&op.source, base)
    {
        let (target_path, line, col) = crate::pyast::inspect_file(&py_path)
            .ok()
            .and_then(|m| m.locations.get(&op.py_name).cloned())
            .unwrap_or((py_path, 0, 0));
        let pos = json!({ "line": line, "character": col });
        return json!({ "uri": format!("file://{}", target_path.display()), "range": { "start": pos, "end": pos } });
    }
    for item in doc.ast.iter().flat_map(|a| &a.items) {
        let sp = match item {
            Item::Let { pat, value, .. } => find_pat_span(pat, &word).or_else(|| match value {
                Expr::TableBlock(tb, _) => tb
                    .fields
                    .iter()
                    .find(|f| f.name == word)
                    .map(|f| f.span)
                    .or_else(|| tb.columns.iter().find_map(|c| find_pat_span(&c.pat, &word))),
                _ => None,
            }),
            Item::Fn { name, span, .. }
            | Item::OpDecl { name, span, .. }
            | Item::ActorDecl { name, span, .. }
                if name == &word =>
            {
                Some(*span)
            }
            Item::PyImport { items, .. } => items.iter().find(|i| i.local_name() == word).map(|i| i.span),
            _ => None,
        };
        if let Some(span) = sp {
            return json!({ "uri": doc.uri, "range": span_to_range(&doc.text, span) });
        }
    }
    Value::Null
}

fn find_pat_span(pat: &Pattern, target: &str) -> Option<Span> {
    match pat {
        Pattern::Ident(n, sp) | Pattern::Typed { name: n, span: sp, .. } if n == target => Some(*sp),
        Pattern::Tuple(ps, _) => ps.iter().find_map(|p| find_pat_span(p, target)),
        _ => None,
    }
}

pub(crate) fn word_at(text: &str, line: u32, ch: u32) -> (String, String) {
    let (off, bytes) = (pos_to_offset(text, line, ch), text.as_bytes());
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let s = bytes[..off].iter().rposition(|&b| !is_id(b)).map_or(0, |i| i + 1);
    let e = bytes[off..].iter().position(|&b| !is_id(b)).map_or(bytes.len(), |i| off + i);
    let ps = if s > 0 && bytes[s - 1] == b'.' {
        bytes[..s - 1].iter().rposition(|&b| !is_id(b)).map_or(0, |i| i + 1)
    } else {
        s
    };
    (text[ps..s].to_string(), text[s..e].to_string())
}
