//! Editor handlers over a caller-supplied snapshot, including unsaved buffers.
//! The caller owns protocol framing, invalidation and cancellation.
use crate::syntax::{self, Expr, Item, Kind, Token};
use serde_json::{Value, json};
use tl_core::{Map, Result, Set, digest, invalid, repo_path, runtime};
use tl_graph::{Schema, SourceMap, TypeSpec};
use tl_source::Vfs;

mod assist;
mod graph;
mod guidance;
mod index;
mod navigation;
mod projection;
mod references;
mod semantic;
mod signature;

pub fn capabilities() -> Value {
    json!({
        "positionEncoding":"utf-16",
        "textDocumentSync":1,
        "hoverProvider":true,
        "foldingRangeProvider":true,
        "completionProvider":{"triggerCharacters":[".", "@", "(", ",","{","\""]},
        "signatureHelpProvider":{"triggerCharacters":["(", ","]},
        "codeActionProvider":{"codeActionKinds":["quickfix"]},
        "documentSymbolProvider":true,
        "referencesProvider":true,
        "renameProvider":{"prepareProvider":true},
        "experimental":{"tensorlane":{"version":1,"graph":true,"graphDiagnostics":true,"target":true,"source":true}},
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
            // The editor already displays the path and range next to the message.
            let detail = d.message.strip_prefix(&format!("{path}:")).unwrap_or(&d.message).trim_start();
            let message =
                detail.strip_prefix(&format!("{}:{}:", d.line, d.column)).unwrap_or(detail).trim_start();
            json!({"source":"tensorlane","severity":severity,"code":d.code,
            "message":message,"range":text.range(at,end)})
        })
        .collect::<Vec<_>>();
    json!({"kind":"full","items":items})
}

fn syntax_errors(text: &Text<'_>) -> Vec<Value> {
    let Err(error) = syntax::parse(text.src) else { return vec![] };
    let msg = error.to_string();
    let at = crate::diagnostics::syntax_offset(text.src, &msg);
    let end = at + text.src[at..].chars().next().map_or(0, char::len_utf8);
    vec![json!({"source":"tensorlane","code":"syntax","severity":1,"message":msg,"range":text.range(at,end)})]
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
    labels: graph::Labels,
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
        if matches!(
            method,
            "textDocument/formatting" | "textDocument/codeAction" | "textDocument/foldingRange"
        ) || (self.checked.is_none() && method.starts_with("textDocument/semanticTokens/"))
        {
            return request(vfs, path, method, params, None);
        }
        if self.checked.is_none() {
            self.checked = Some(frontend.check_with(vfs, &mut |map| self.labels = graph::labels(map))?);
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
        if method == "tensorlane/graph" && compiled.is_none() {
            return graph::unavailable(vfs, path, &check.diagnostics, params);
        }
        if method == "tensorlane/source" {
            let file = repo_path(params["path"].as_str().unwrap_or_default())?;
            if !file.starts_with('@')
                || ![".py", ".pyi", ".rs", ".tlane"].iter().any(|suffix| file.ends_with(suffix))
            {
                return Err(invalid("expected a mounted source file"));
            }
            return Ok(Value::String(vfs.text(file)?));
        }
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
                let Some(at) = doc.byte(&params["position"]) else { return Ok(Value::Null) };
                let Some(name) = index.lookup(src, at, false) else { return Ok(Value::Null) };
                references::find(vfs, path, params, method, (at, name), c, |changed| {
                    frontend.compile(changed)
                })
            }
            "tensorlane/target" => {
                let Some(c) = compiled else { return Ok(Value::Null) };
                let Some(name) = doc.byte(&params["position"]).and_then(|at| index.lookup(src, at, true))
                else {
                    return Ok(Value::Null);
                };
                Ok(graph::target(c, path, name))
            }
            "tensorlane/graph" => graph::project(vfs, compiled.unwrap(), path, &doc, index, &self.labels),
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
        "textDocument/foldingRange" => return Ok(guidance::folds(&doc)),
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
        "textDocument/completion" => Ok(assist::completion(vfs, path, source, at(), index)),
        "textDocument/signatureHelp" => {
            let tokens = assist::input(source, at());
            Ok(signature::call(source, &tokens)
                .and_then(|(name, arg, first)| {
                    let f = index.functions.get(name)?;
                    let args = &tokens[first..];
                    let current = args.rsplit(|t| t.text == ",").next()?;
                    let key = current.first().filter(|_| current.get(1).is_some_and(|t| t.text == "="));
                    let named = key.and_then(|k| {
                        f.args().iter().position(|param| param.split(':').next() == Some(k.text))
                    });
                    Some(f.help(name, named.unwrap_or(arg)))
                })
                .unwrap_or(Value::Null))
        }
        "textDocument/documentSymbol" => Ok(assist::outline(doc, path, index)),
        "textDocument/codeAction" => Ok(assist::fixes(doc, params)),
        "textDocument/semanticTokens/full" | "textDocument/semanticTokens/full/delta" => {
            semantic::tokens(doc, index, method.ends_with("/delta").then_some(&params["previousResultId"]))
        }
        "textDocument/hover" | "textDocument/definition" => {
            navigation::navigate(vfs, path, params, index, doc, compiled, method.ends_with("/hover"))
        }
        "textDocument/inlayHint" => {
            let start = doc.byte(&params["range"]["start"]).unwrap_or(0);
            let end = doc.byte(&params["range"]["end"]).unwrap_or(source.len());
            let mut hints: Vec<_> = index
                .names
                .iter()
                .filter(|(_, d)| d.file == path && d.hint && (start..=end).contains(&d.end))
                .filter_map(|(name, d)| {
                    let scope = compiled
                        .and_then(|c| {
                            c.graph.nodes.get(&c.names.tables.get(&crate::key(path, name))?.row.node)
                        })
                        .and_then(graph::invocation);
                    let tooltip = scope.map_or_else(|| d.detail.clone(), |s| format!("{} · {s}", d.detail));
                    let table = compiled.and_then(|c| c.names.tables.get(&crate::key(path, name)));
                    let label = match table.map(|t| t.schema.as_slice()) {
                        Some([f]) if f.name == "value" => format!(": {}", index::ty(&f.ty)),
                        Some(_) => return None,
                        _ if d.detail.len() > 44 => ": …".into(),
                        _ => d.detail.clone(),
                    };
                    Some(json!({"position":doc.position(d.end),"label":label,"tooltip":tooltip,"kind":1}))
                })
                .collect();
            hints.extend(assist::argument_hints(doc, index, start..end));
            Ok(json!(hints))
        }
        _ => Err(invalid("unsupported editor request")),
    }
}
