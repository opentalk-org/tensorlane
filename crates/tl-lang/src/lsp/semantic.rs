use super::{Kind, Result, Text, Token, Value, digest, index, json, name_at, syntax};
use sqlparser::{
    dialect::GenericDialect,
    keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS},
    tokenizer::{Location, Token as SqlToken, Tokenizer},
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
];

struct Encoder<'a> {
    doc: &'a Text<'a>,
    previous: (usize, usize),
    data: Vec<u32>,
}
impl Encoder<'_> {
    fn emit(&mut self, mut start: usize, end: usize, role: &str, decl: bool) {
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

    fn sql_part(&mut self, start: usize, end: usize) {
        let s = &self.doc.src[start..end];
        let lines = Text::new(s);
        let offset = |loc: Location| {
            let line = lines.lines.get((loc.line - 1) as usize).copied().unwrap_or(s.len());
            line + s[line..].chars().take((loc.column - 1) as usize).map(char::len_utf8).sum::<usize>()
        };
        let mut tokens = vec![];
        // The tokenizer retains the valid prefix of an unfinished query.
        let _ = Tokenizer::new(&GenericDialect, s).tokenize_with_location_into_buf(&mut tokens);
        for token in tokens {
            let a = offset(token.span.start);
            let b = offset(token.span.end);
            let role = match token.token {
                SqlToken::Whitespace(_) if s[a..b].trim().is_empty() => continue,
                SqlToken::Whitespace(_) => "comment",
                SqlToken::Word(w) if keyword(w.keyword) => "sqlKeyword",
                SqlToken::Word(_) => "sqlColumn",
                SqlToken::Number(..) => "number",
                SqlToken::SingleQuotedString(_) | SqlToken::DoubleQuotedString(_) => "string",
                _ => "operator",
            };
            self.emit(start + a, start + b, role, false);
        }
    }

    fn sql(&mut self, t: Token<'_>, index: &index::Index) {
        let mut start = t.start + 1;
        let end = t.end - 1;
        for range in splices(&t) {
            self.sql_part(start, range.start - 2);
            start = range.end + 1;
            let name = &self.doc.src[range.clone()];
            let role = index.names.get(name.trim()).map_or("variable", |d| d.role);
            self.emit(range.start, range.end, role, false);
        }
        self.sql_part(start, end);
    }
}
pub(super) fn splices<'a>(t: &'a Token<'_>) -> impl Iterator<Item = std::ops::Range<usize>> + 'a {
    let mut next = 0;
    t.text.match_indices("${").filter_map(move |(off, _)| {
        if off < next || t.text[..off].bytes().rev().take_while(|c| *c == b'\\').count() % 2 != 0 {
            return None;
        }
        let start = off + 2;
        let end = start + t.text[start..].find('}')?;
        next = end + 1;
        Some(t.start + start..t.start + end)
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
    if index.keywords.contains(&t.start) {
        return "keyword";
    }
    if let Some(role) = index.declarations.get(&t.start) {
        return role;
    }
    if index.tune.contains(&t.start) {
        return "tune";
    }
    match t.text {
        "key" if next == "=" => "property",
        "from" | "import" | "as" | "pkg" | "type" | "let" | "external" | "extend" | "temp" | "op"
        | "actor" | "deterministic" | "fn" | "return" | "loop" | "until" | "broadcast" | "latest" | "sql"
        | "secret" | "key" | "tune" | "true" | "false" | "none" => "keyword",
        "str" | "int" | "float" | "bool" | "bytes" | "blob" | "tensor" | "timestamp" | "list" => "type",
        _ if prev == "temp" => "temp",
        _ if prev == "actor" => "actor",
        _ if matches!(prev, "let" | "external") => "table",
        _ => {
            let qualified = name_at(src, t.start).map_or(t.text, |x| x.0);
            if let Some(d) = index.names.get(qualified).or_else(|| index.names.get(t.text)) {
                d.role
            } else if next == "(" {
                "op"
            } else if prev == "." || next == ":" {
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
    let mut enc = Encoder { doc, previous: (0, 0), data: Vec::new() };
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
