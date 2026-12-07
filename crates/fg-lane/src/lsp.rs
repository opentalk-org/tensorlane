//! Pure-Rust stdio JSON-RPC 2.0 Language Server Protocol implementation for `.tlane`.

use crate::ast::{Expr, File, Item, Pattern, Span};
use crate::check::{CheckReport, Diag, check_partial};
use crate::lsp_features::{code_actions, completions, format_document, inlay_hints, semantic_tokens};
use crate::parser::{ParseError, parse};
use crate::pyast::resolve_py_source;
use crate::resolve::{load_project_with_overrides, resolve_file};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;

/// Run the `.tlane` LSP server over standard input and output (strict by default).
pub fn serve_stdio() -> io::Result<()> {
    serve_stdio_with_strict(true)
}

/// Run the `.tlane` LSP server over stdio with explicit strictness (matching `fg check [--no-strict]`).
pub fn serve_stdio_with_strict(strict: bool) -> io::Result<()> {
    LspServer::new(strict).serve(io::stdin().lock(), io::stdout().lock())
}

/// Run the `.tlane` LSP server over stdio with a custom request hook (for `fg/plan`, `fg/status`, `fg/sql`).
pub fn serve_stdio_with_handler(
    strict: bool,
    mut on_custom: impl FnMut(&str, &Value) -> Option<Result<Value, String>>,
) -> io::Result<()> {
    let mut server = LspServer::new(strict);
    let (mut reader, mut writer) = (io::stdin().lock(), io::stdout().lock());
    while let Some(msg) = read_message(&mut reader)? {
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        if method == "exit" {
            break;
        }
        let id = msg.get("id").cloned();
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        if let Some(res) = on_custom(method, &params) {
            if let Some(id) = id {
                let out = match res {
                    Ok(v) => ok(Some(id), v),
                    Err(e) => {
                        json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32000, "message": e } })
                    }
                };
                write_message(&mut writer, &out)?;
            }
            continue;
        }
        for out in server.handle_message(&msg) {
            write_message(&mut writer, &out)?;
        }
    }
    Ok(())
}

/// Analyzed state of one open `.tlane` document.
#[derive(Clone, Debug)]
pub(crate) struct DocState {
    pub uri: String,
    pub path: Option<PathBuf>,
    pub text: String,
    pub ast: Option<File>,
    pub report: Option<CheckReport>,
    pub diags: Vec<Value>,
}

/// Stateful JSON-RPC 2.0 LSP server for `.tlane` documents.
pub struct LspServer {
    docs: HashMap<String, DocState>,
    strict: bool,
    shutdown: bool,
}

impl Default for LspServer {
    fn default() -> Self {
        Self::new(true)
    }
}

impl LspServer {
    /// Create a new LSP server with the given `fg check` strictness.
    pub fn new(strict: bool) -> Self {
        Self { docs: HashMap::new(), strict, shutdown: false }
    }
    /// Serve LSP messages from `reader` and write responses/notifications to `writer`.
    pub fn serve<R: BufRead, W: Write>(&mut self, mut reader: R, mut writer: W) -> io::Result<()> {
        while let Some(msg) = read_message(&mut reader)? {
            if msg.get("method").and_then(Value::as_str) == Some("exit") {
                break;
            }
            for out in self.handle_message(&msg) {
                write_message(&mut writer, &out)?;
            }
        }
        Ok(())
    }

    /// Process a single JSON-RPC message and return zero or more outgoing messages.
    pub fn handle_message(&mut self, msg: &Value) -> Vec<Value> {
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        let id = msg.get("id").cloned();
        let p = msg.get("params").cloned().unwrap_or(Value::Null);
        let uri = p.pointer("/textDocument/uri").and_then(Value::as_str).unwrap_or("").to_string();
        let pos = || {
            let g = |k| p.pointer(k).and_then(Value::as_u64).unwrap_or(0) as u32;
            (g("/position/line"), g("/position/character"))
        };
        let doc = self.docs.get(&uri);

        match method {
            "initialize" => vec![ok(id, init_result())],
            "initialized" => Vec::new(),
            "shutdown" => {
                self.shutdown = true;
                vec![ok(id, Value::Null)]
            }
            "textDocument/didOpen" => {
                self.open_or_update(uri, p.pointer("/textDocument/text").and_then(Value::as_str).unwrap_or("").into())
            }
            "textDocument/didChange" => {
                let text = p
                    .pointer("/contentChanges")
                    .and_then(Value::as_array)
                    .and_then(|a| a.last()?.get("text")?.as_str())
                    .unwrap_or("")
                    .into();
                self.open_or_update(uri, text)
            }
            "textDocument/didSave" => match p.get("text").and_then(Value::as_str) {
                Some(t) => self.open_or_update(uri, t.into()),
                None => doc.map(|d| vec![pub_diags(&uri, &d.diags)]).unwrap_or_default(),
            },
            "textDocument/didClose" => {
                self.docs.remove(&uri);
                vec![pub_diags(&uri, &[])]
            }
            "textDocument/semanticTokens/full" => {
                vec![ok(id, doc.map(semantic_tokens).unwrap_or_else(|| json!({"data": []})))]
            }
            "textDocument/inlayHint" => vec![ok(id, doc.map(inlay_hints).unwrap_or_else(|| json!([])))],
            "textDocument/completion" => {
                let (l, c) = pos();
                vec![ok(id, doc.map(|d| completions(d, l, c)).unwrap_or_else(|| json!([])))]
            }
            "textDocument/codeAction" => {
                vec![ok(id, doc.map(|d| code_actions(d, &p)).unwrap_or_else(|| json!([])))]
            }
            "textDocument/formatting" => vec![ok(id, doc.map(format_document).unwrap_or_else(|| json!([])))],
            "textDocument/hover" => {
                let (l, c) = pos();
                vec![ok(id, doc.map(|d| hover(d, l, c)).unwrap_or(Value::Null))]
            }
            "textDocument/definition" => {
                let (l, c) = pos();
                vec![ok(id, doc.map(|d| definition(d, l, c)).unwrap_or(Value::Null))]
            }
            "fg/graph" => {
                let target_uri = p
                    .get("uri")
                    .and_then(Value::as_str)
                    .or_else(|| p.pointer("/textDocument/uri").and_then(Value::as_str))
                    .unwrap_or("");
                let target_path = p
                    .get("file")
                    .and_then(Value::as_str)
                    .map(PathBuf::from)
                    .or_else(|| uri_to_path(target_uri));
                let Some(path) = target_path else {
                    return vec![json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32602, "message": "missing 'uri' or 'file' param" }
                    })];
                };
                let overrides: HashMap<PathBuf, String> = self
                    .docs
                    .values()
                    .filter_map(|d| {
                        let p = d.path.as_ref()?;
                        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.clone());
                        Some((canon, d.text.clone()))
                    })
                    .collect();
                match crate::graph::build_graph(&path, &overrides) {
                    Ok(g) => vec![ok(id, serde_json::to_value(g).unwrap_or(Value::Null))],
                    Err(e) => vec![json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32000, "message": e }
                    })],
                }
            }
            _ => id
                .map(|i| vec![json!({ "jsonrpc": "2.0", "id": i, "error": { "code": -32601, "message": format!("method not found: {method}") } })])
                .unwrap_or_default(),
        }
    }

    fn open_or_update(&mut self, uri: String, text: String) -> Vec<Value> {
        let mut overrides = HashMap::new();
        for d in self.docs.values() {
            if let Some(p) = &d.path {
                overrides.insert(std::fs::canonicalize(p).unwrap_or_else(|_| p.clone()), d.text.clone());
            }
        }
        if let Some(p) = uri_to_path(&uri) {
            overrides.insert(std::fs::canonicalize(&p).unwrap_or(p), text.clone());
        }
        let mut doc = analyze_doc(uri.clone(), text, &overrides, self.strict);
        if doc.report.is_none()
            && let Some(prev) = self.docs.get(&uri)
        {
            doc.report = prev.report.clone();
        }
        let notif = pub_diags(&uri, &doc.diags);
        self.docs.insert(uri, doc);
        vec![notif]
    }
}

fn init_result() -> Value {
    json!({
        "capabilities": {
            "textDocumentSync": 1,
            "hoverProvider": true,
            "definitionProvider": true,
            "completionProvider": { "triggerCharacters": [".", "("] },
            "inlayHintProvider": true,
            "codeActionProvider": true,
            "documentFormattingProvider": true,
            "semanticTokensProvider": {
                "full": true,
                "legend": {
                    "tokenTypes": [
                        "function", "class", "property", "variable",
                        "type", "operator", "keyword", "parameter", "namespace"
                    ],
                    "tokenModifiers": ["declaration", "readonly"]
                }
            }
        },
        "serverInfo": { "name": "fg-lsp", "version": env!("CARGO_PKG_VERSION") }
    })
}

fn analyze_doc(uri: String, text: String, overrides: &HashMap<PathBuf, String>, strict: bool) -> DocState {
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

fn hover(doc: &DocState, line: u32, ch: u32) -> Value {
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

fn definition(doc: &DocState, line: u32, ch: u32) -> Value {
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

/// Read one `Content-Length:` framed JSON-RPC message; returns `Ok(None)` on clean EOF.
pub fn read_message<R: BufRead>(r: &mut R) -> io::Result<Option<Value>> {
    let (mut len, mut line) = (None::<usize>, String::new());
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            len = v.trim().parse().ok();
        }
    }
    let size = len.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing Content-Length"))?;
    let mut buf = vec![0u8; size];
    r.read_exact(&mut buf)?;
    serde_json::from_slice(&buf).map(Some).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Write one `Content-Length:` framed JSON-RPC message.
pub fn write_message<W: Write>(w: &mut W, msg: &Value) -> io::Result<()> {
    let body = serde_json::to_vec(msg).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    write!(w, "Content-Length: {}\r\n\r\n", body.len())?;
    w.write_all(&body)?;
    w.flush()
}

fn ok(id: Option<Value>, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id.unwrap_or(Value::Null), "result": result })
}

fn pub_diags(uri: &str, diags: &[Value]) -> Value {
    json!({ "jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": { "uri": uri, "diagnostics": diags } })
}

fn make_diag(text: &str, span: Span, message: String) -> Value {
    make_diag_with_severity(text, span, message, 1)
}

fn make_diag_with_severity(text: &str, span: Span, message: String, severity: u8) -> Value {
    json!({ "range": span_to_range(text, span), "severity": severity, "source": "fg-lane", "message": message })
}

pub(crate) fn span_to_range(text: &str, span: Span) -> Value {
    if span.start < span.end && span.end <= text.len() {
        let ((sl, sc), (el, ec)) = (offset_to_pos(text, span.start), offset_to_pos(text, span.end));
        return json!({ "start": { "line": sl, "character": sc }, "end": { "line": el, "character": ec } });
    }
    let (l, c) = (span.line.saturating_sub(1), span.col.saturating_sub(1));
    json!({ "start": { "line": l, "character": c }, "end": { "line": l, "character": c + 1 } })
}

pub(crate) fn offset_to_pos(text: &str, byte_offset: usize) -> (u32, u32) {
    let mut off = byte_offset.min(text.len());
    while off > 0 && !text.is_char_boundary(off) {
        off -= 1;
    }
    let prefix = &text[..off];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() as u32;
    let line_start = prefix.rfind('\n').map_or(0, |i| i + 1);
    (line, text[line_start..off].encode_utf16().count() as u32)
}

pub(crate) fn pos_to_offset(text: &str, target_line: u32, target_char: u32) -> usize {
    let mut off = 0usize;
    for (i, line) in text.split_inclusive('\n').enumerate() {
        if i as u32 == target_line {
            let mut u16_col = 0u32;
            for (bi, ch) in line.char_indices() {
                if ch == '\n' || ch == '\r' || u16_col >= target_char {
                    return off + bi;
                }
                u16_col += ch.len_utf16() as u32;
            }
            return off + line.trim_end_matches(['\r', '\n']).len();
        }
        off += line.len();
    }
    text.len()
}

fn word_at(text: &str, line: u32, ch: u32) -> (String, String) {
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

fn uri_to_path(uri: &str) -> Option<PathBuf> {
    let b = uri.strip_prefix("file://")?.as_bytes();
    let (mut out, mut i) = (String::with_capacity(b.len()), 0);
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Some(byte) =
                std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(byte as char);
            i += 3;
        } else {
            out.push(b[i] as char);
            i += 1;
        }
    }
    Some(PathBuf::from(out))
}

#[cfg(test)]
#[path = "tests/lsp.rs"]
mod tests;
