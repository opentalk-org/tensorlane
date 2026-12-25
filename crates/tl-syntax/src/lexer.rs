use super::{Error, Result, invalid};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Ident,
    String,
    Number,
    Sql,
    Comment,
    Symbol,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Token<'s> {
    pub kind: Kind,
    pub text: &'s str,
    pub start: usize,
    pub end: usize,
}

pub(super) fn reserved(name: &str) -> bool {
    matches!(
        name,
        "list"
            | "from"
            | "import"
            | "as"
            | "pkg"
            | "type"
            | "let"
            | "external"
            | "extend"
            | "temp"
            | "op"
            | "actor"
            | "deterministic"
            | "fn"
            | "return"
            | "loop"
            | "until"
            | "stream"
            | "broadcast"
            | "latest"
            | "sql"
            | "secret"
            | "key"
            | "tune"
            | "true"
            | "false"
            | "none"
            | "dict"
            | "Any"
    )
}

pub(super) fn error(src: &str, pos: usize, msg: &str) -> Error {
    let before = &src[..pos];
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
    invalid(format!("{line}:{column}: {msg}"))
}

fn quoted(src: &str, start: usize, delim: char) -> Result<usize> {
    let mut chars = src[start + 1..].char_indices();
    while let Some((i, c)) = chars.next() {
        if c == delim {
            return Ok(start + i + 2);
        }
        if c == '\\' {
            chars.next();
        }
    }
    Err(error(src, start, "unterminated quoted literal"))
}

fn digits(bytes: &[u8], mut i: usize) -> Option<usize> {
    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
        if bytes.get(i) == Some(&b'_') {
            i += 1;
        }
    }
    if i == 0 || !bytes[i - 1].is_ascii_digit() { None } else { Some(i) }
}

fn number(src: &str) -> Option<usize> {
    let b = src.as_bytes();
    let mut i = digits(b, 0)?;
    if b.get(i) == Some(&b'.') && b.get(i + 1).is_some_and(u8::is_ascii_digit) {
        i = digits(b, i + 1)?;
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        i = digits(b, i)?;
    }
    for suffix in ["ms", "s", "m", "h", "KB", "MB", "GB"] {
        if src[i..].starts_with(suffix) {
            i += suffix.len();
            break;
        }
    }
    (!b.get(i).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')).then_some(i)
}

pub(crate) fn canonical_number(text: &str) -> Option<String> {
    let n = text.replace('_', "");
    for (unit, scale) in [("KB", 1_i64 << 10), ("MB", 1 << 20), ("GB", 1 << 30)] {
        if let Some(size) = n.strip_suffix(unit) {
            if let Ok(whole) = size.parse::<i64>() {
                return Some(whole.checked_mul(scale)?.to_string());
            }
            // A fractional size (`1.5GB`, no exponent) rounds to the nearest byte.
            if size.contains(['e', 'E']) {
                return None;
            }
            let bytes = (size.parse::<f64>().ok()? * scale as f64).round();
            return (bytes.is_finite() && bytes < i64::MAX as f64).then(|| (bytes as i64).to_string());
        }
    }
    let duration = [("ms", 0.001), ("s", 1.), ("m", 60.), ("h", 3600.)]
        .into_iter()
        .find_map(|(unit, scale)| n.strip_suffix(unit).map(|s| (s, scale)));
    if duration.is_some() || n.contains(['.', 'e', 'E']) {
        let (num, scale) = duration.unwrap_or((&n, 1.));
        let v = num.parse::<f64>().ok()? * scale;
        return serde_json::Number::from_f64(v).map(|n| n.to_string());
    }
    n.parse::<i64>().ok().map(|n| n.to_string())
}

/// Tokens include comments and preserve source spelling. Offsets are UTF-8 bytes.
pub fn lex(src: &str) -> Result<Vec<Token<'_>>> {
    tokens(src, false)
}

pub(crate) fn lex_splice(src: &str) -> Result<Vec<Token<'_>>> {
    tokens(src, true)
}

fn tokens(src: &str, splice: bool) -> Result<Vec<Token<'_>>> {
    use Kind::{Comment, Ident, Number, Sql, String, Symbol};
    let mut tokens = Vec::new();
    let mut end = 0;
    while end < src.len() {
        let rest = &src[end..];
        let start = end;
        let kind = match rest.as_bytes()[0] {
            c if c.is_ascii_whitespace() => {
                end += 1;
                continue;
            }
            b'/' if rest.starts_with("//") => {
                end += rest.find(['\n', '\r']).unwrap_or(rest.len());
                Comment
            }
            b'/' if rest.starts_with("/*") => {
                end +=
                    rest[2..].find("*/").ok_or_else(|| error(src, start, "unterminated block comment"))? + 4;
                Comment
            }
            b'"' => {
                end = quoted(src, start, '"')?;
                // The splice consumer decodes and validates the JSON string.
                if !splice {
                    serde_json::from_str::<std::string::String>(&src[start..end])
                        .map_err(|_| error(src, start, "invalid string literal"))?;
                }
                String
            }
            b'`' => {
                end = quoted(src, start, '`')?;
                Sql
            }
            b'0'..=b'9' => {
                end += number(rest).ok_or_else(|| error(src, start, "invalid number"))?;
                Number
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                end += rest.bytes().take_while(|c| c.is_ascii_alphanumeric() || *c == b'_').count();
                Ident
            }
            _ => {
                if let Some(op) =
                    ["...", "==", "!=", "<=", ">=", "&&", "||"].into_iter().find(|op| rest.starts_with(op))
                {
                    end += op.len();
                } else if b"()[]{}.,:?!@+-*/=<>|".contains(&rest.as_bytes()[0]) {
                    end += 1;
                } else {
                    return Err(error(src, start, "unexpected character"));
                }
                Symbol
            }
        };
        tokens.push(Token { kind, start, end, text: &src[start..end] });
        if splice && rest.starts_with('}') {
            break;
        }
    }
    Ok(tokens)
}
