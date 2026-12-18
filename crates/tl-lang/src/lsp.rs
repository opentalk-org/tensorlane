//! Editor handlers over a caller-supplied snapshot, including unsaved buffers.
//! The caller owns protocol framing, invalidation and cancellation.
use crate::syntax::{self, Expr, Item, Kind, Token};
use serde_json::{Value, json};
use tl_core::{Map, Result, Set, digest, invalid, repo_path, runtime};
use tl_graph::{Schema, SourceMap, TypeSpec};
use tl_source::Vfs;

mod assist;
mod graph;
mod index;
mod references;
mod semantic;
mod signature;

pub fn capabilities() -> Value {
    json!({
        "positionEncoding":"utf-16",
        "textDocumentSync":1,
        "hoverProvider":true,
        "completionProvider":{"triggerCharacters":[".", "@", "(", ","]},
        "signatureHelpProvider":{"triggerCharacters":["(", ","]},
        "codeActionProvider":{"codeActionKinds":["quickfix"]},
        "documentSymbolProvider":true,
        "referencesProvider":true,
        "renameProvider":{"prepareProvider":true},
        "experimental":{"tensorlane":{"version":1,"graph":true,"target":true}},
        "definitionProvider":true,
        "inlayHintProvider":true,
        "documentFormattingProvider":true,
        "diagnosticProvider":{"interFileDependencies":true,"workspaceDiagnostics":false},
        "semanticTokensProvider":{
            "legend":{"tokenTypes":semantic::LEGEND,"tokenModifiers":["declaration"]},
            "full":{"delta":true}
        }
    })
}

struct Text<'a> {
    src: &'a str,
    lines: Vec<usize>,
}
impl<'a> Text<'a> {
    fn new(src: &'a str) -> Self {
        Self { src, lines: std::iter::once(0).chain(src.match_indices('\n').map(|(i, _)| i + 1)).collect() }
    }
    fn coordinates(&self, byte: usize) -> (usize, usize) {
        let byte = self.src.floor_char_boundary(byte.min(self.src.len()));
        let line = self.lines.partition_point(|p| *p <= byte) - 1;
        (line, self.src[self.lines[line]..byte].encode_utf16().count())
    }
    fn position(&self, byte: usize) -> Value {
        let (line, character) = self.coordinates(byte);
        json!({"line":line,"character":character})
    }
    fn range(&self, start: usize, end: usize) -> Value {
        json!({"start":self.position(start),"end":self.position(end)})
    }
    fn byte(&self, position: &Value) -> Option<usize> {
        let line = position["line"].as_u64()? as usize;
        let mut count = position["character"].as_u64()? as usize;
        let mut offset = *self.lines.get(line)?;
        for c in self.src[offset..].chars() {
            if count == 0 || c == '\n' {
                break;
            }
            count = count.saturating_sub(c.len_utf16());
            offset += c.len_utf8();
        }
        Some(offset)
    }
}

pub(super) fn diagnostics(src: &str, path: &str, findings: &[crate::Diagnostic]) -> Value {
    let text = Text::new(src);
    let items = findings
        .iter()
        .filter(|d| d.file == path)
        .map(|d| {
            let at = src.floor_char_boundary(d.offset.min(src.len()));
            let width = src[at..].bytes().take_while(|c| c.is_ascii_alphanumeric() || *c == b'_').count();
            let end = at + width.max(src[at..].chars().next().map_or(0, char::len_utf8));
            let severity = if d.severity == crate::Severity::Error { 1 } else { 2 };
            json!({"source":"tensorlane","severity":severity,"code":d.code,
            "message":d.message,"range":text.range(at,end)})
        })
        .collect::<Vec<_>>();
    json!({"kind":"full","items":items})
}

fn syntax_errors(text: &Text<'_>) -> Vec<Value> {
    let Err(error) = syntax::parse(text.src) else { return vec![] };
    let msg = error.to_string();
    let at = crate::diagnostics::syntax_offset(text.src, &msg);
    let end = at + text.src[at..].chars().next().map_or(0, char::len_utf8);
    vec![json!({"source":"tensorlane","severity":1,"message":msg,"range":text.range(at,end)})]
}

fn name_at(src: &str, at: usize) -> Option<(&str, &str)> {
    let (before, after) = src.split_at_checked(at)?;
    let ident = |c: char| c == '_' || c.is_ascii_alphanumeric();
    let end = at + after.chars().take_while(|c| ident(*c)).count();
    let start = at - before.chars().rev().take_while(|c| ident(*c)).count();
    let path_start = start - src[..start].chars().rev().take_while(|c| ident(*c) || *c == '.').count();
    (end != start).then_some((&src[path_start..end], &src[start..end]))
}

fn uri(params: &Value, path: &str, file: &str) -> String {
    let uri = params["textDocument"]["uri"].as_str().unwrap_or("");
    let mut root = uri;
    for _ in path.split('/') {
        root = root.rsplit_once('/').map_or("", |(dir, _)| dir);
    }
    let file = file.replace('%', "%25").replace(' ', "%20").replace('#', "%23").replace('?', "%3F");
    if root.is_empty() { format!("file:///{file}") } else { format!("{root}/{file}") }
}

/// A single immutable snapshot in an editor session. Discard on any
/// document edit or external dependency change. No cache in batch compilers.
#[derive(Default)]
pub struct Editor {
    checked: Option<crate::Check>,
    document: Option<(String, String, index::Index)>,
}

impl Editor {
    pub fn request<S: crate::SqlLogicalValidator>(
        &mut self,
        frontend: &mut crate::Frontend<S>,
        vfs: &dyn Vfs,
        path: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value> {
        vfs.ensure_current()?;
        // Highlighting and local repairs must also work during incomplete edits.
        if matches!(method, "textDocument/formatting" | "textDocument/codeAction")
            || (self.checked.is_none() && method.starts_with("textDocument/semanticTokens/"))
        {
            return request(vfs, path, method, params, None);
        }
        if self.checked.is_none() {
            self.checked = Some(frontend.check(vfs)?);
        }
        let check = self.checked.as_ref().unwrap();
        if method == "textDocument/diagnostic" {
            let mut report = diagnostics(&vfs.text(path)?, path, &check.diagnostics);
            let mut related = Map::new();
            for group in check.diagnostics.chunk_by(|a, b| a.file == b.file) {
                let file = &group[0].file;
                if file != path && !file.starts_with('@') {
                    let src = vfs.text(file).unwrap_or_default();
                    related.insert(uri(params, path, file), diagnostics(&src, file, group));
                }
            }
            if !related.is_empty() {
                report["relatedDocuments"] = json!(related)
            }
            return Ok(report);
        }
        let compiled = check.compilation.as_ref();
        if self.document.as_ref().is_none_or(|(file, _, _)| file != path) {
            let sources = crate::leaf::Sources::new(vfs)?;
            let index = index::Index::new(&sources, path, compiled.map(|c| &c.names), true)?;
            self.document = Some((path.to_owned(), sources.text(path)?.to_owned(), index));
        }
        let (_, src, index) = self.document.as_ref().unwrap();
        let doc = Text::new(src);
        match method {
            "textDocument/references" | "textDocument/prepareRename" | "textDocument/rename" => {
                let Some(c) = compiled else { return Ok(Value::Null) };
                references::find(vfs, path, params, method, &doc, c, |changed| frontend.compile(changed))
            }
            "tensorlane/target" => {
                let Some(c) = compiled else { return Ok(Value::Null) };
                let Some(name) = doc.byte(&params["position"]).and_then(|at| index.lookup(src, at, true))
                else {
                    return Ok(Value::Null);
                };
                Ok(graph::target(c, path, name))
            }
            "tensorlane/graph" => {
                let c = compiled
                    .ok_or_else(|| invalid("resolve project diagnostics before inspecting the graph"))?;
                Ok(graph::project(c, path, &doc, index))
            }
            "textDocument/codeLens" => {
                Ok(compiled.map_or_else(|| json!([]), |c| graph::lenses(c, path, &doc, index)))
            }
            _ => answer(vfs, path, method, params, &doc, index, compiled),
        }
    }
}

pub fn request(
    vfs: &dyn Vfs,
    path: &str,
    method: &str,
    params: &Value,
    map: Option<&SourceMap>,
) -> Result<Value> {
    let source = vfs.text(repo_path(path)?)?;
    let doc = Text::new(&source);
    match method {
        "textDocument/diagnostic" => return Ok(json!({"kind":"full","items":syntax_errors(&doc)})),
        "textDocument/formatting" => {
            return Ok(json!([{"range":doc.range(0,source.len()),"newText":syntax::format(&source)?}]));
        }
        "textDocument/codeAction" => return Ok(assist::fixes(&doc, params)),
        _ => {}
    }
    let sources = crate::leaf::Sources::new(vfs)?;
    let index = index::Index::new(&sources, path, map, !method.starts_with("textDocument/semanticTokens/"))?;
    answer(vfs, path, method, params, &doc, &index, None)
}

fn answer(
    vfs: &dyn Vfs,
    path: &str,
    method: &str,
    params: &Value,
    doc: &Text<'_>,
    index: &index::Index,
    compiled: Option<&tl_graph::Compilation>,
) -> Result<Value> {
    let source = doc.src;
    let at = || doc.byte(&params["position"]).unwrap_or(source.len());
    match method {
        "textDocument/completion" => Ok(assist::completion(source, at(), index)),
        "textDocument/signatureHelp" => {
            let tokens = assist::input(source, at());
            Ok(signature::call(source, &tokens)
                .and_then(|(name, arg)| index.functions.get(name).map(|f| f.help(name, arg)))
                .unwrap_or(Value::Null))
        }
        "textDocument/documentSymbol" => Ok(assist::outline(doc, path, index)),
        "textDocument/codeAction" => Ok(assist::fixes(doc, params)),
        "textDocument/semanticTokens/full" | "textDocument/semanticTokens/full/delta" => {
            semantic::tokens(doc, index, method.ends_with("/delta").then_some(&params["previousResultId"]))
        }
        "textDocument/hover" | "textDocument/definition" => {
            let Some(name) = index.lookup(source, at(), false) else { return Ok(Value::Null) };
            let Some(def) = index.names.get(name) else { return Ok(Value::Null) };
            if method.ends_with("/hover") {
                let mut value = format!("{} {name}{}", def.role, def.detail);
                if let Some(extra) = compiled.and_then(|c| graph::details(c, path, name)) {
                    value.push('\n');
                    value.push_str(&extra);
                }
                return Ok(json!({"contents":{"kind":"plaintext","value":value}}));
            }
            let (file, start, end) = index
                .functions
                .get(name)
                .and_then(|f| f.target.as_ref())
                .map_or((&def.file, def.start, def.end), |(file, start, end)| (file, *start, *end));
            if file.starts_with('@') {
                return Ok(Value::Null);
            }
            let target = vfs.text(file)?;
            Ok(json!({"uri":uri(params,path,file),"range":Text::new(&target).range(start,end)}))
        }
        "textDocument/inlayHint" => {
            let start = doc.byte(&params["range"]["start"]).unwrap_or(0);
            let end = doc.byte(&params["range"]["end"]).unwrap_or(source.len());
            let hints: Vec<_> = index
                .names
                .iter()
                .filter(|(_, d)| d.file == path && d.hint && (start..=end).contains(&d.end))
                .map(|(name, d)| {
                    let scope = compiled
                        .and_then(|c| {
                            c.graph.nodes.get(&c.names.tables.get(&crate::key(path, name))?.row.node)
                        })
                        .and_then(graph::invocation);
                    let label = scope.map_or_else(|| d.detail.clone(), |s| format!("{} · {s}", d.detail));
                    json!({"position":doc.position(d.end),"label":label,"kind":1})
                })
                .collect();
            Ok(json!(hints))
        }
        _ => Err(invalid("unsupported editor request")),
    }
}
