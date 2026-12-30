//! Splits a statement into tokens and remembers where they are, which the parser of `tl_sql` keeps to itself.
use std::borrow::Cow;

use super::guard::SqlGuardError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Word,
    /// An identifier in double quotes.
    Quoted,
    Literal,
    /// A single character of anything else.
    Symbol,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Token<'a> {
    pub text: &'a str,
    pub start: usize,
    kind: Kind,
}

impl Token<'_> {
    pub fn end(&self) -> usize {
        self.start + self.text.len()
    }

    pub fn is_word(&self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    /// The name that an identifier stands for.
    pub fn name(&self) -> Option<Cow<'_, str>> {
        match self.kind {
            Kind::Word => Some(self.text.into()),
            Kind::Quoted => Some(self.text[1..self.text.len() - 1].replace("\"\"", "\"").into()),
            Kind::Literal | Kind::Symbol => None,
        }
    }

    /// The text of a word, an identifier, a number or a string.
    pub fn value(&self) -> Option<Cow<'_, str>> {
        let string = self.text.strip_prefix('\'').and_then(|text| text.strip_suffix('\''));
        match (self.kind, string) {
            (Kind::Literal, Some(string)) => Some(string.replace("''", "'").into()),
            (Kind::Literal, None) => Some(self.text.into()),
            _ => self.name(),
        }
    }
}

/// Tokens without whitespace and comments.
pub(super) fn tokenize(sql: &str) -> Result<Vec<Token<'_>>, SqlGuardError> {
    let mut tokens = Vec::new();
    let mut start = 0;
    while let Some(first) = sql[start..].chars().next() {
        let rest = &sql[start..];
        let (kind, length) = match first {
            _ if first.is_whitespace() => (None, first.len_utf8()),
            '-' if rest.starts_with("--") => (None, rest.find('\n').unwrap_or(rest.len())),
            '/' if rest.starts_with("/*") => (None, comment(rest)?),
            'E' | 'e' if rest[1..].starts_with('\'') => (Some(Kind::Literal), 1 + quoted(&rest[1..], true)?),
            '\'' => (Some(Kind::Literal), quoted(rest, false)?),
            '"' => (Some(Kind::Quoted), quoted(rest, false)?),
            '$' if let Some(tag) = dollar_tag(rest) => {
                let body = &rest[tag.len()..];
                let end = body.find(tag).ok_or_else(|| unterminated("dollar-quoted string"))?;
                (Some(Kind::Literal), end + 2 * tag.len())
            }
            _ if first.is_alphabetic() || first == '_' => {
                (Some(Kind::Word), span(rest, |c| c.is_alphanumeric() || matches!(c, '_' | '$')))
            }
            '0'..='9' => (Some(Kind::Literal), span(rest, |c| c.is_ascii_alphanumeric() || c == '.')),
            _ => (Some(Kind::Symbol), first.len_utf8()),
        };
        tokens.extend(kind.map(|kind| Token { text: &rest[..length], start, kind }));
        start += length;
    }
    Ok(tokens)
}

fn unterminated(what: &str) -> SqlGuardError {
    SqlGuardError::syntax(format!("unterminated {what}"))
}

fn span(text: &str, inside: impl Fn(char) -> bool) -> usize {
    text.find(|c| !inside(c)).unwrap_or(text.len())
}

/// Length of a block comment, which can contain others.
fn comment(text: &str) -> Result<usize, SqlGuardError> {
    let bytes = text.as_bytes();
    let (mut at, mut depth) = (2, 1usize);
    while depth > 0 {
        at += match bytes.get(at..at + 2) {
            Some(b"/*") => {
                depth += 1;
                2
            }
            Some(b"*/") => {
                depth -= 1;
                2
            }
            Some(_) => 1,
            None => return Err(unterminated("block comment")),
        };
    }
    Ok(at)
}

/// Length of text between two equal quotes. Two of them inside stand for one.
fn quoted(text: &str, backslash: bool) -> Result<usize, SqlGuardError> {
    let bytes = text.as_bytes();
    let mut at = 1;
    while let Some(byte) = bytes.get(at) {
        at += match byte {
            b'\\' if backslash => 2,
            _ if *byte != bytes[0] => 1,
            _ if bytes.get(at + 1) == Some(byte) => 2,
            _ => return Ok(at + 1),
        };
    }
    Err(unterminated(if bytes[0] == b'"' { "quoted identifier" } else { "string literal" }))
}

/// The delimiter `$tag$`, if the text starts with one. `$1` is a parameter.
fn dollar_tag(text: &str) -> Option<&str> {
    let name = span(&text[1..], |c| c.is_ascii_alphanumeric() || c == '_');
    text[1 + name..].starts_with('$').then(|| &text[..name + 2])
}
