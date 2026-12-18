//! SQL controls where interpolation can start. Between its braces the
//! pipeline lexer owns strings, numeric suffixes, comments and identifiers.
use super::{GenericDialect, Result, Token, Tokenizer, invalid, syntax};
use crate::syntax::{Kind, lex_splice};
use sqlparser::tokenizer::{Location, TokenWithSpan, Whitespace};

struct Cursor<'a> {
    rest: &'a str,
    position: Location,
}

impl Cursor<'_> {
    fn advance(&mut self, n: usize) {
        for c in self.rest[..n].chars() {
            if c == '\n' {
                self.position.line += 1;
                self.position.column = 1;
            } else {
                self.position.column += 1;
            }
        }
        self.rest = &self.rest[n..];
    }

    fn seek(&mut self, end: Location) -> Result<()> {
        let missing = || invalid("invalid SQL span");
        let mut column = self.position.column;
        for _ in self.position.line..end.line {
            self.rest = self.rest.split_once('\n').ok_or_else(missing)?.1;
            column = 1;
        }
        let count = end.column.checked_sub(column).ok_or_else(missing)? as usize;
        if count > 0 {
            let mut chars = self.rest.chars();
            chars.nth(count - 1).ok_or_else(missing)?;
            self.rest = chars.as_str();
        }
        self.position = end;
        Ok(())
    }

    fn splice(&mut self, output: &mut Vec<TokenWithSpan>) -> Result<()> {
        let mut previous = 0;
        for part in lex_splice(self.rest)? {
            self.advance(part.start - previous);
            let start = self.position;
            self.advance(part.end - part.start);
            previous = part.end;
            let token = match (part.kind, part.text) {
                (Kind::Ident, name) => Token::make_word(name, None),
                (Kind::Number, n) => Token::Number(n.to_string(), false),
                (Kind::String, text) => {
                    Token::SingleQuotedString(serde_json::from_str(text).map_err(syntax)?)
                }
                (Kind::Comment, text) => Token::Whitespace(Whitespace::MultiLineComment(text.to_owned())),
                (_, ".") => Token::Period,
                (_, "-") => Token::Minus,
                (_, "}") => Token::RBrace,
                _ => return Err(invalid("invalid SQL interpolation")),
            };
            output.push(TokenWithSpan::new(token, start.span_to(self.position)));
            if part.text == "}" {
                return Ok(());
            }
        }
        Err(invalid("unclosed SQL interpolation"))
    }
}

fn shift(mut loc: Location, base: Location) -> Location {
    if loc.line == 1 {
        loc.column += base.column - 1;
    }
    loc.line += base.line - 1;
    loc
}

/// Ask SQL to confirm the next possible opener, skipping those in quoted
/// text or comments. Grow the prefix geometrically if SQL hides it.
pub(crate) fn tokens(src: &str, output: &mut Vec<TokenWithSpan>) -> Result<()> {
    let mut cursor = Cursor { rest: src, position: Location::new(1, 1) };
    let mut window = 0;
    while !cursor.rest.is_empty() {
        let start = output.len();
        let base = cursor.position;
        let size = if window == 0 {
            cursor.rest.find("${").map_or(cursor.rest.len(), |i| i + 2)
        } else {
            cursor.rest.ceil_char_boundary(window.min(cursor.rest.len()))
        };
        let prefix = &cursor.rest[..size];
        #[cfg(test)]
        SQL_BYTES.set(SQL_BYTES.get() + prefix.len());
        let parsed = Tokenizer::new(&GenericDialect, prefix).tokenize_with_location_into_buf(output);
        let splice = output[start..].windows(2).position(|p| {
            matches!(&p[0].token, Token::Placeholder(s) if s == "$") && p[1].token == Token::LBrace
        });
        if let Some(i) = splice {
            output.truncate(start + i + 2);
        } else if size < cursor.rest.len() {
            // Keep complete SQL terms. Only resume after a token that
            // cannot change when the next character becomes available.
            let keep = output[start..]
                .iter()
                .rposition(|t| {
                    matches!(t.token, Token::Comma | Token::Whitespace(Whitespace::Space | Whitespace::Tab))
                })
                .map_or(0, |i| i + 1);
            output.truncate(start + keep);
        }
        for item in &mut output[start..] {
            item.span = shift(item.span.start, base).span_to(shift(item.span.end, base));
        }
        if splice.is_none() && size == cursor.rest.len() {
            return parsed.map_err(syntax);
        }
        let remaining = cursor.rest.len();
        if let Some(item) = output[start..].last() {
            if splice.is_some() && window == 0 {
                cursor.rest = &cursor.rest[size..];
                cursor.position = item.span.end;
            } else {
                cursor.seek(item.span.end)?;
            }
        }
        if splice.is_some() {
            #[cfg(test)]
            let before = cursor.rest.len();
            cursor.splice(output)?;
            #[cfg(test)]
            SQL_BYTES.set(SQL_BYTES.get() + before - cursor.rest.len());
            window = 0;
        } else {
            window = size * 2 - (remaining - cursor.rest.len());
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static SQL_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[test]
fn escaped_splices_do_not_scan_every_following_suffix() {
    for atom in [
        r#"${"quoted\"}é"}"#,
        "${// '\n 7}",
        "'${x}', ${7}",
        r#"'${}', ${"x"}"#,
        r#"'☀ ${x} 🦆', ${"quoted\"}é"}"#,
        r#"'💬 ${outer} ${inner}'"#,
        "4 /* ${opaque} */",
    ] {
        let terms = vec![atom; 128].join(", ");
        let query = format!("SELECT {terms}, '💬 ${{ignored}}', ${{last}} AS last FROM ${{input}}");
        SQL_BYTES.set(0);
        assert_eq!(super::references(&query).unwrap(), ["last", "input"]);
        let work = SQL_BYTES.get();
        assert!(work >= query.len() && work <= 4 * query.len() + 128, "scanned {work} SQL bytes for {atom}");
    }
}
