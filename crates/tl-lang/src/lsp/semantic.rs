use super::{Kind, Result, Text, Token, Value, digest, index, json, syntax};
use sqlparser::{
    keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS},
    tokenizer::{Location, Token as SqlToken},
};

pub(super) const LEGEND: &[&str] = &[
    "keyword",
    "type",
    "table",
    "temp",
    "op",
    "actor",
    "function",
    "loop",
    "tune",
    "namespace",
    "property",
    "variable",
    "string",
    "number",
    "operator",
    "comment",
    "sqlKeyword",
    "sqlColumn",
    "storageKeyword",
    "sqlFunction",
    "constantTable",
];

struct Encoder<'a> {
    doc: &'a Text<'a>,
    constants: &'a tl_core::Set<String>,
    previous: (usize, usize),
    data: Vec<u32>,
}
impl Encoder<'_> {
    fn emit(&mut self, mut start: usize, end: usize, role: &str, decl: bool) {
        let role = if role == "table" && self.constants.contains(&self.doc.src[start..end]) {
            "constantTable"
        } else {
            role
        };
        let kind = LEGEND.iter().position(|k| *k == role).expect("known token role");
        for part in self.doc.src[start..end].split_inclusive('\n') {
            let (line, col) = self.doc.coordinates(start);
            let len = part.trim_end_matches(['\r', '\n']).encode_utf16().count();
            if len > 0 {
                let dl = line - self.previous.0;
                let dc = if dl == 0 { col - self.previous.1 } else { col };
                self.data.extend([dl as u32, dc as u32, len as u32, kind as u32, u32::from(decl)]);
                self.previous = (line, col);
            }
            start += part.len();
        }
    }

    fn sql(&mut self, t: Token<'_>, index: &index::Index) {
        let mut parts = sql_parts(&t).peekable();
        while let Some((mut range, part)) = parts.next() {
            let role = match part {
                SqlPart::Text("sqlColumn")
                    if self.doc.src[range.end..t.end].trim_start().starts_with('(') =>
                {
                    "sqlFunction"
                }
                SqlPart::Text(role) => role,
                SqlPart::Splice(mut name) => {
                    // A contiguous qualified reference is one semantic token.
                    // Preserve individual token ranges around any trivia.
                    while let Some((next, SqlPart::Splice(path))) = parts.peek()
                        && &self.doc.src[range.end..next.start] == "."
                    {
                        range.end = next.end;
                        name.clone_from(path);
                        parts.next();
                    }
                    index.names.get(&name).map_or("variable", |d| d.role)
                }
            };
            self.emit(range.start, range.end, role, false);
        }
    }
}

enum SqlPart {
    Text(&'static str),
    Splice(String),
}

// Use the same tokenizer as query::interpolate. Quoted SQL text and comments
// are atomic, even if they contain ${...} or a closing brace.
fn sql_parts(t: &Token<'_>) -> impl Iterator<Item = (std::ops::Range<usize>, SqlPart)> {
    let source = &t.text[1..t.text.len() - 1];
    let lines = Text::new(source);
    let offset = move |loc: Location| {
        let line = lines.lines.get((loc.line - 1) as usize).copied().unwrap_or(source.len());
        line + source[line..].chars().take((loc.column - 1) as usize).map(char::len_utf8).sum::<usize>()
    };
    let mut tokens = vec![];
    // Keep the valid prefix of an unfinished query.
    let _ = crate::query::sql_tokens(source, &mut tokens);
    let base = t.start + 1;
    let mut splice = None::<String>;
    let mut numeric = false;
    tokens.into_iter().filter_map(move |token| {
        let start = offset(token.span.start);
        let end = offset(token.span.end);
        let range = base + start..base + end;
        let role = match token.token {
            SqlToken::Placeholder(p) if p == "$" && source[start..].starts_with("${") => {
                splice = Some(String::new());
                numeric = false;
                return None;
            }
            SqlToken::LBrace if splice.is_some() => return None,
            SqlToken::RBrace if splice.take().is_some() => return None,
            SqlToken::Whitespace(_) if source[start..end].trim().is_empty() => return None,
            SqlToken::Whitespace(_) => "comment",
            SqlToken::Period if splice.is_some() => return None,
            SqlToken::Number(..) | SqlToken::Minus if splice.is_some() => {
                numeric = true;
                "number"
            }
            SqlToken::Word(w) if let Some(path) = &mut splice => {
                if w.quote_style.is_some() {
                    "string"
                } else if numeric {
                    "number"
                } else if matches!(w.value.as_str(), "true" | "false" | "none") {
                    "keyword"
                } else {
                    if !path.is_empty() {
                        path.push('.');
                    }
                    path.push_str(&w.value);
                    return Some((range, SqlPart::Splice(path.clone())));
                }
            }
            SqlToken::Word(w) if keyword(w.keyword) => "sqlKeyword",
            SqlToken::Word(_) => "sqlColumn",
            SqlToken::Number(..) => "number",
            SqlToken::SingleQuotedString(_) | SqlToken::DoubleQuotedString(_) => "string",
            _ => "operator",
        };
        Some((range, SqlPart::Text(role)))
    })
}

/// Use the compiler's SQL dependency visitor to disambiguate aliases. Do
/// not infer a column for a string, a comment or a shadowed alias.
pub(super) fn sql_fields(t: &Token<'_>) -> Vec<(std::ops::Range<usize>, String)> {
    let source = &t.text[1..t.text.len() - 1];
    let Ok(deps) = crate::query::dependencies(source) else { return vec![] };
    let parts = sql_parts(t).collect::<Vec<_>>();
    parts
        .windows(3)
        .filter_map(|w| {
            if !matches!(w[0].1, SqlPart::Text("sqlColumn")) || !matches!(w[2].1, SqlPart::Text("sqlColumn"))
            {
                return None;
            }
            let raw = |r: &std::ops::Range<usize>| &t.text[r.start - t.start..r.end - t.start];
            if raw(&w[1].0) != "." {
                return None;
            }
            let field = raw(&w[2].0).trim_matches('"');
            let table = deps.source_for(raw(&w[0].0).trim_matches('"'), field)?;
            Some((w[2].0.clone(), format!("{table}.{field}")))
        })
        .collect()
}

pub(super) fn splices(t: &Token<'_>) -> impl Iterator<Item = (std::ops::Range<usize>, String)> {
    sql_parts(t).filter_map(|(range, part)| match part {
        SqlPart::Splice(path) => Some((range, path)),
        _ => None,
    })
}

fn keyword(k: Keyword) -> bool {
    use Keyword::{
        AND, AS, ASC, BETWEEN, BY, CASE, DESC, DISTINCT, ELSE, EXISTS, FALSE, IN, IS, LIKE, NOT, NULL, OR,
        OVER, SELECT, THEN, TRUE, WHEN,
    };
    RESERVED_FOR_TABLE_ALIAS.contains(&k)
        || matches!(
            k,
            SELECT
                | BY
                | AS
                | IN
                | AND
                | OR
                | IS
                | NOT
                | NULL
                | TRUE
                | FALSE
                | LIKE
                | BETWEEN
                | WHEN
                | THEN
                | ELSE
                | CASE
                | OVER
                | DISTINCT
                | EXISTS
                | DESC
                | ASC
        )
}
fn ident(index: &index::Index, t: Token<'_>, src: &str, prev: &str, next: &str) -> &'static str {
    if prev != "." && matches!(t.text, "let" | "type" | "fn" | "op" | "actor" | "external" | "sql") {
        return "storageKeyword";
    }
    if index.keywords.contains(&t.start) {
        return "keyword";
    }
    if let Some(role) = index.declarations.get(&t.start) {
        return role;
    }
    if index.tune.contains(&t.start) {
        return "tune";
    }
    if prev == "." || index.selected.contains_key(&t.start) {
        // A projected column may not have a checked schema yet. Its name
        // cannot resolve to a coincidentally named top-level binding.
        return index
            .lookup(src, t.start, false)
            .and_then(|path| index.names.get(path))
            .map_or(if next == "(" { "op" } else { "property" }, |d| d.role);
    }
    match t.text {
        "key" if next == "=" => "property",
        "from" | "import" | "as" | "pkg" | "extend" | "temp" | "deterministic" | "return" | "loop"
        | "until" | "broadcast" | "latest" | "secret" | "key" | "tune" | "true" | "false" | "none" => {
            "keyword"
        }
        "str" | "int" | "float" | "bool" | "bytes" | "blob" | "tensor" | "timestamp" | "list" => "type",
        _ if prev == "temp" => "temp",
        _ if prev == "actor" => "actor",
        _ if matches!(prev, "let" | "external") => "table",
        _ => {
            if let Some(d) = index.names.get(t.text) {
                d.role
            } else if next == "(" {
                "op"
            } else if next == ":" {
                "property"
            } else {
                "variable"
            }
        }
    }
}

pub(super) fn tokens(doc: &Text<'_>, index: &index::Index, previous: Option<&Value>) -> Result<Value> {
    let list = match syntax::lex(doc.src) {
        Ok(tokens) => tokens,
        Err(e) => {
            let at = crate::diagnostics::syntax_offset(doc.src, &e.to_string());
            syntax::lex(&doc.src[..at])?
        }
    };
    let mut enc = Encoder { doc, constants: &index.constants, previous: (0, 0), data: Vec::new() };
    let mut prev = "";
    for (i, t) in list.iter().copied().enumerate() {
        let role = match t.kind {
            Kind::Sql => {
                enc.sql(t, index);
                continue;
            }
            Kind::String => "string",
            Kind::Number => "number",
            Kind::Comment => "comment",
            Kind::Symbol if matches!(t.text, "." | "," | ":") => {
                prev = t.text;
                continue;
            }
            Kind::Symbol => "operator",
            Kind::Ident => ident(index, t, doc.src, prev, list.get(i + 1).map_or("", |t| t.text)),
        };
        enc.emit(t.start, t.end, role, index.declarations.contains_key(&t.start));
        if t.kind != Kind::Comment {
            prev = t.text;
        }
    }
    // A compact identifier suffices for stateless replacement edits. An invalid
    // or unknown ID receives a full response, as required by the protocol.
    let data = enc.data;
    let hash = digest("lsp tokens", data.iter().map(|n| n.to_le_bytes()));
    let id = format!("{}:{hash}", data.len());
    if let Some(old) = previous.and_then(Value::as_str) {
        if old == id {
            return Ok(json!({"resultId":id,"edits":[]}));
        }
        if let Some((count, hash)) = old.split_once(':')
            && hash.len() == 64
            && hash.bytes().all(|b| b.is_ascii_hexdigit())
            && let Ok(count) = count.parse::<u32>()
        {
            return Ok(json!({"resultId":id,"edits":[{"start":0,"deleteCount":count,"data":data}]}));
        }
    }
    Ok(json!({"resultId":id,"data":data}))
}
