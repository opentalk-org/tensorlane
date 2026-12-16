//! Stateless editor handlers. The caller supplies the current repository snapshot
//! (including unsaved buffers), the optional compiler map, and the protocol shell.
use crate::syntax::{self, Expr, Item, Kind, Token};
use serde_json::{Value, json};
use tl_core::{Map, Result, Set, digest, invalid, repo_path, runtime};
use tl_graph::{Schema, SourceMap, TypeSpec};
use tl_source::Vfs;

mod index;
mod semantic;

pub fn capabilities() -> Value {
    json!({
        "positionEncoding":"utf-16",
        "textDocumentSync":1,
        "hoverProvider":true,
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

fn syntax_errors(text: &Text<'_>) -> Vec<Value> {
    let Err(error) = syntax::parse(text.src) else { return vec![] };
    let msg = error.to_string();
    let mut parts = msg.splitn(3, ':');
    let mut parse_number = || parts.next().and_then(|n| n.parse::<usize>().ok()).unwrap_or(1) - 1;
    let (line, col) = (parse_number(), parse_number());
    let start = text.lines.get(line).copied().unwrap_or(0);
    let at = start + text.src[start..].chars().take(col).map(char::len_utf8).sum::<usize>();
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

pub fn request(
    vfs: &dyn Vfs,
    path: &str,
    method: &str,
    params: &Value,
    map: Option<&SourceMap>,
) -> Result<Value> {
    let vfs = &crate::leaf::Sources::new(vfs)?;
    let source = vfs.text(repo_path(path)?)?;
    let doc = Text::new(source);
    match method {
        "textDocument/diagnostic" => return Ok(json!({"kind":"full","items":syntax_errors(&doc)})),
        "textDocument/formatting" => {
            return Ok(json!([{"range":doc.range(0,source.len()),"newText":syntax::format(source)?}]));
        }
        _ => {}
    }
    let index = index::Index::new(vfs, path, map)?;
    match method {
        "textDocument/semanticTokens/full" | "textDocument/semanticTokens/full/delta" => {
            semantic::tokens(&doc, &index, method.ends_with("/delta").then_some(&params["previousResultId"]))
        }
        "textDocument/hover" | "textDocument/definition" => {
            let Some((name, short)) = doc.byte(&params["position"]).and_then(|at| name_at(source, at)) else {
                return Ok(Value::Null);
            };
            let Some(def) = index.names.get(name).or_else(|| index.names.get(short)) else {
                return Ok(Value::Null);
            };
            if method.ends_with("/hover") {
                return Ok(
                    json!({"contents":{"kind":"plaintext","value":format!("{} {name}{}",def.role,def.detail)}}),
                );
            }
            let target = vfs.text(&def.file)?;
            Ok(json!({"uri":uri(params,path,&def.file),"range":Text::new(target).range(def.start,def.end)}))
        }
        "textDocument/inlayHint" => {
            let start = doc.byte(&params["range"]["start"]).unwrap_or(0);
            let end = doc.byte(&params["range"]["end"]).unwrap_or(source.len());
            let hints: Vec<_> = index
                .names
                .values()
                .filter(|d| d.file == path && d.hint && (start..=end).contains(&d.end))
                .map(|d| json!({"position":doc.position(d.end),"label":d.detail,"kind":1}))
                .collect();
            Ok(json!(hints))
        }
        _ => Err(invalid("unsupported editor request")),
    }
}
