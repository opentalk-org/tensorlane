//! Pure-Rust stdio JSON-RPC 2.0 Language Server Protocol implementation for `.tlane`.

use crate::ast::{File, Span};
use crate::check::CheckReport;
use crate::lsp_features::{code_actions, completions, format_document, inlay_hints, semantic_tokens};
use crate::lsp_nav::{analyze_doc, definition, hover};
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

pub(crate) fn uri_to_path(uri: &str) -> Option<PathBuf> {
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

/// Stateless single-request LSP helper for browser/HTTP IDEs.
pub fn lsp_one_shot(uri: &str, text: &str, method: &str, line: u32, col: u32) -> String {
    let mut srv = LspServer::new(true);
    let open = json!({
        "jsonrpc": "2.0",
        "method": "textDocument/didOpen",
        "params": { "textDocument": { "uri": uri, "text": text } }
    });
    let diags_out = srv.handle_message(&open);
    let diags = diags_out
        .first()
        .and_then(|v| v.pointer("/params/diagnostics"))
        .cloned()
        .unwrap_or_else(|| json!([]));
    if method == "diagnostics" {
        return diags.to_string();
    }
    let full = if method.contains('/') { method.to_owned() } else { format!("textDocument/{method}") };
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": full,
        "params": {
            "textDocument": { "uri": uri },
            "position": { "line": line, "character": col },
            "range": { "start": { "line": line, "character": col }, "end": { "line": line, "character": col } },
            "context": { "diagnostics": diags }
        }
    });
    srv.handle_message(&req)
        .into_iter()
        .next()
        .and_then(|v| v.get("result").cloned())
        .unwrap_or(Value::Null)
        .to_string()
}

#[cfg(test)]
#[path = "tests/lsp.rs"]
mod tests;
