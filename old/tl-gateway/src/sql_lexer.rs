//! PostgreSQL-compatible SQL lexical scanner for read-only statement inspection.

use crate::sql_guard::SqlGuardError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Token {
    /// Unquoted identifier or keyword; stores uppercase form and original text.
    Word { upper: String, raw: String },
    /// Double-quoted SQL identifier with unescaped content.
    Quoted(String),
    /// String or dollar-quoted literal (content not inspected for keywords).
    Literal,
    /// Numeric literal.
    Number,
    /// Single-character punctuation (`;`, `(`, `)`, `,`, `.`, etc.).
    Punct(char),
}

impl Token {
    pub(crate) fn is_word(&self, kw: &str) -> bool {
        matches!(self, Self::Word { upper, .. } if upper == kw)
    }

    pub(crate) fn ident_text(&self) -> Option<&str> {
        match self {
            Self::Word { raw, .. } => Some(raw.as_str()),
            Self::Quoted(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

pub(crate) fn tokenize(sql: &str) -> Result<Vec<Token>, SqlGuardError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Single-line comment `--`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Nested block comment `/* ... */`
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth != 0 {
                return Err(SqlGuardError::syntax("unterminated block comment"));
            }
            continue;
        }
        // Escape string literal `E'...'` or `e'...'`
        if matches!(b, b'E' | b'e') && bytes.get(i + 1) == Some(&b'\'') {
            i = scan_single_quoted(bytes, i + 2, true)?;
            tokens.push(Token::Literal);
            continue;
        }
        // Standard single-quoted string `'...'`
        if b == b'\'' {
            i = scan_single_quoted(bytes, i + 1, false)?;
            tokens.push(Token::Literal);
            continue;
        }
        // Dollar-quoted string `$tag$...$tag$`
        if b == b'$'
            && let Some(end) = scan_dollar_quoted(bytes, i)?
        {
            i = end;
            tokens.push(Token::Literal);
            continue;
        }
        // Double-quoted identifier `"..."`
        if b == b'"' {
            i += 1;
            let mut ident = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        ident.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    let ch = sql[i..].chars().next().ok_or_else(|| SqlGuardError::syntax("invalid utf-8"))?;
                    ident.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed {
                return Err(SqlGuardError::syntax("unterminated quoted identifier"));
            }
            tokens.push(Token::Quoted(ident));
            continue;
        }
        // Unquoted identifier or keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            let raw = sql[start..i].to_owned();
            let upper = raw.to_ascii_uppercase();
            tokens.push(Token::Word { upper, raw });
            continue;
        }
        // Number literal
        if b.is_ascii_digit() {
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.') {
                i += 1;
            }
            tokens.push(Token::Number);
            continue;
        }
        tokens.push(Token::Punct(b as char));
        i += 1;
    }

    Ok(tokens)
}

fn scan_single_quoted(bytes: &[u8], mut i: usize, backslash_escape: bool) -> Result<usize, SqlGuardError> {
    while i < bytes.len() {
        if backslash_escape && bytes[i] == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return Ok(i + 1);
        }
        i += 1;
    }
    Err(SqlGuardError::syntax("unterminated string literal"))
}

fn scan_dollar_quoted(bytes: &[u8], start: usize) -> Result<Option<usize>, SqlGuardError> {
    let mut j = start + 1;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    if bytes.get(j) != Some(&b'$') {
        return Ok(None);
    }
    let tag = &bytes[start..=j];
    let mut i = j + 1;
    while i + tag.len() <= bytes.len() {
        if &bytes[i..i + tag.len()] == tag {
            return Ok(Some(i + tag.len()));
        }
        i += 1;
    }
    Err(SqlGuardError::syntax("unterminated dollar-quoted string"))
}
