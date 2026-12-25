//! Editor handlers over a caller-supplied snapshot, including unsaved buffers.
//! The caller owns protocol framing, invalidation and cancellation.
#![forbid(unsafe_code)]
use serde_json::{Value, json};
use tl_core::{Map, Result, Set, digest, invalid, repo_path, runtime};
use tl_graph::{Schema, SourceMap, TypeSpec};
use tl_source::Vfs;
use tl_syntax::{self as syntax, Expr, Item, Kind, Token};

mod assist;
mod expansion;
mod graph;
mod guidance;
mod index;
mod navigation;
mod pages;
mod projection;
mod recovery;
mod references;
mod roles;
mod semantic;
mod signature;

pub use pages::plain;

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
        "experimental":{"tensorlane":{"version":1,"graph":true,"graphDiagnostics":true,"target":true,"source":true,"operation":true}},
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

fn diagnostics(src: &str, path: &str, findings: &[tl_lang::Diagnostic]) -> Value {
    let text = Text::new(src);
    let items = findings
        .iter()
        .filter(|d| d.file == path)
        .map(|d| {
            let at = src.floor_char_boundary(d.offset.min(src.len()));
            let width = src[at..].bytes().take_while(|c| c.is_ascii_alphanumeric() || *c == b'_').count();
            let end = at + width.max(src[at..].chars().next().map_or(0, char::len_utf8));
            let severity = if d.severity == tl_lang::Severity::Error { 1 } else { 2 };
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
    let at = tl_syntax::syntax_offset(text.src, &msg);
    let end = at + text.src[at..].chars().next().map_or(0, char::len_utf8);
    vec![json!({"source":"tensorlane","code":"syntax","severity":1,"message":msg,"range":text.range(at,end)})]
}

// Bare revision suffixes and @ options are not references to bindings.
// Callers pass tokens with comments removed.
fn is_symbol(tokens: &[Token<'_>], i: usize) -> bool {
    tokens[i].kind == Kind::Ident && (i == 0 || tokens[i - 1].text != "@")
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
const SOURCES: [&str; 4] = [".py", ".pyi", ".rs", ".tlane"];

#[derive(Default)]
pub struct Editor {
    checked: Option<tl_lang::Check>,
    labels: graph::Labels,
    hints: Option<SourceMap>,
    document: Option<(String, String, index::Index)>,
    /// `tensorlane/fileRoles`, once per compilation.
    roles: Option<Value>,
}

impl Editor {
    /// `tensorlane/fileRoles`, computed once per compilation.
    fn roles(&mut self, vfs: &dyn Vfs) -> Result<&Value> {
        if self.roles.is_none() {
            let compiled = self.checked.as_ref().and_then(|c| c.compilation.as_ref());
            self.roles = Some(roles::roles(vfs, compiled)?);
        }
        Ok(self.roles.as_ref().unwrap())
    }

    /// An editor over a commit that the owner already compiled, with its
    /// restored version bindings (rekeyed historical producers). Requests
    /// then answer for exactly that snapshot, like any other editor session.
    pub fn archived(compilation: tl_graph::Compilation) -> Self {
        Self {
            labels: graph::labels(&compilation.names),
            checked: Some(tl_lang::Check { compilation: Some(compilation), diagnostics: Vec::new() }),
            ..Self::default()
        }
    }

    pub fn request<S: tl_lang::SqlLogicalValidator>(
        &mut self,
        frontend: &mut tl_lang::Frontend<S>,
        vfs: &dyn Vfs,
        path: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value> {
        vfs.ensure_current()?;
        if plain(method, path) {
            return pages::answer(vfs, method, path, params);
        }
        // Highlighting and local repairs must also work during incomplete edits.
        if matches!(
            method,
            "textDocument/formatting" | "textDocument/codeAction" | "textDocument/foldingRange"
        ) || (self.checked.is_none() && method.starts_with("textDocument/semanticTokens/"))
        {
            return editor_request(vfs, path, method, params, None);
        }
        if self.checked.is_none() {
            self.checked = Some(frontend.check_with(vfs, &mut |observed| match observed {
                tl_lang::Observed::Complete(map) => self.labels = graph::labels(map),
                tl_lang::Observed::Partial(map) => self.hints = Some(*map),
            })?);
        }
        if method == "tensorlane/fileRoles" {
            return Ok(self.roles(vfs)?.clone());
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
        if method == "tensorlane/operation" {
            let Some(c) = compiled else { return Ok(Value::Null) };
            return graph::operation(vfs, c, params);
        }
        if method == "tensorlane/graph" && compiled.is_none() {
            return graph::unavailable(vfs, path, &check.diagnostics, params);
        }
        // Project and mounted sources, read through the same Vfs the compiler
        // uses (an editor's buffers, or an archived commit for the Workbench).
        if method == "tensorlane/source" {
            let file = repo_path(params["path"].as_str().unwrap_or_default())?;
            // Sources, and the manifests, locks and other text files the
            // Explorer lists; data files open in the Data viewer instead.
            if !SOURCES.iter().any(|suffix| file.ends_with(suffix)) {
                let listed = self.roles(vfs)?["files"]
                    .as_array()
                    .and_then(|files| files.iter().find(|f| f["path"] == file))
                    .is_some_and(|f| f["role"] != "data");
                if !listed || vfs.size(file)? > roles::TEXT_LIMIT {
                    return Err(invalid("expected a source, manifest or lock file"));
                }
            }
            return Ok(Value::String(vfs.text(file)?));
        }
        if method == "tensorlane/files" {
            let mut files = vfs.paths();
            files.retain(|f| SOURCES.iter().any(|suffix| f.ends_with(suffix)));
            files.sort();
            return Ok(json!(files));
        }
        if compiled.is_none()
            && self.hints.is_none()
            && matches!(method, "textDocument/completion" | "textDocument/hover" | "textDocument/definition")
        {
            self.hints = Some(recovery::schemas(frontend, vfs, &check.diagnostics)?);
            if self.hints.as_ref().is_some_and(|h| !h.tables.is_empty()) {
                self.document = None;
            }
        }
        if self.document.as_ref().is_none_or(|(file, _, _)| file != path) {
            let sources = tl_leaf::Sources::new(vfs)?;
            let index =
                index::Index::new(&sources, path, compiled.map(|c| &c.names).or(self.hints.as_ref()), true)?;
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

/// Supply checked names for this snapshot, or `None` for syntax-based editing.
pub fn editor_request(
    vfs: &dyn Vfs,
    path: &str,
    method: &str,
    params: &Value,
    names: Option<&SourceMap>,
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
    let sources = tl_leaf::Sources::new(vfs)?;
    let index =
        index::Index::new(&sources, path, names, !method.starts_with("textDocument/semanticTokens/"))?;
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
                .and_then(|call| {
                    let f = index.functions.get(call.name)?;
                    let current = &tokens[call.current..];
                    if current.first().is_some_and(|t| t.text == "@") {
                        return None;
                    }
                    let key = current.first().filter(|_| current.get(1).is_some_and(|t| t.text == "="));
                    let named = key.and_then(|k| {
                        f.args().iter().position(|param| param.split(':').next() == Some(k.text))
                    });
                    Some(f.help(call.name, named.unwrap_or(call.argument)))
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
                            c.graph.nodes.get(&c.names.tables.get(&tl_lang::key(path, name))?.row.node)
                        })
                        .and_then(graph::invocation);
                    let tooltip = scope.map_or_else(|| d.detail.clone(), |s| format!("{}, {s}", d.detail));
                    let table = compiled.and_then(|c| c.names.tables.get(&tl_lang::key(path, name)));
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
