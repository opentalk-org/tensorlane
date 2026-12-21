use crate::error::{Span, SyntaxError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keyword {
    Let,
    External,
    Extend,
    Temp,
    Fn,
    Return,
    Import,
    From,
    As,
    Pkg,
    Op,
    Actor,
    Deterministic,
    Type,
    Key,
    Loop,
    Until,
    Stream,
    Broadcast,
    Latest,
    Sql,
    Secret,
    Tune,
    True,
    False,
    None,
}

const KEYWORDS: &[(&str, Keyword)] = &[
    ("let", Keyword::Let),
    ("external", Keyword::External),
    ("extend", Keyword::Extend),
    ("temp", Keyword::Temp),
    ("fn", Keyword::Fn),
    ("return", Keyword::Return),
    ("import", Keyword::Import),
    ("from", Keyword::From),
    ("as", Keyword::As),
    ("pkg", Keyword::Pkg),
    ("op", Keyword::Op),
    ("actor", Keyword::Actor),
    ("deterministic", Keyword::Deterministic),
    ("type", Keyword::Type),
    ("key", Keyword::Key),
    ("loop", Keyword::Loop),
    ("until", Keyword::Until),
    ("stream", Keyword::Stream),
    ("broadcast", Keyword::Broadcast),
    ("latest", Keyword::Latest),
    ("sql", Keyword::Sql),
    ("secret", Keyword::Secret),
    ("tune", Keyword::Tune),
    ("true", Keyword::True),
    ("false", Keyword::False),
    ("none", Keyword::None),
];

/// Type words lexed as identifiers but, like keywords, not allowed as declared names.
const RESERVED_TYPES: &[&str] =
    &["int", "float", "bool", "str", "bytes", "timestamp", "blob", "tensor", "list", "dict", "Any"];

impl Keyword {
    pub fn as_str(self) -> &'static str {
        KEYWORDS.iter().find(|(_, k)| *k == self).map_or("", |(s, _)| s)
    }
}

/// Whether `word` is reserved and so cannot be a declared or initially referenced name.
pub fn is_reserved(word: &str) -> bool {
    RESERVED_TYPES.contains(&word) || KEYWORDS.iter().any(|(s, _)| *s == word)
}

#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    Keyword(Keyword),
    Ident(String),
    /// An unsigned integer; a preceding unary minus may still bring `2^63` into `i64` range.
    Int(u64),
    Float(f64),
    /// A size literal (`64KB`, `1.5GB`), in bytes.
    Size(u64),
    /// A duration literal (`500ms`, `1.5s`), in seconds.
    Duration(f64),
    String(String),
    /// A backtick template's raw text, splices included; the SQL scanner finds the splices.
    Template(String),
    Eq,
    EqEq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    AndAnd,
    OrOr,
    Bang,
    Plus,
    Minus,
    Star,
    Slash,
    Dot,
    Ellipsis,
    Comma,
    Colon,
    Question,
    Pipe,
    At,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Eof,
}

impl TokenKind {
    pub fn describe(&self) -> String {
        match self {
            TokenKind::Keyword(k) => format!("`{}`", k.as_str()),
            TokenKind::Ident(n) => format!("identifier `{n}`"),
            TokenKind::Int(v) => format!("number `{v}`"),
            TokenKind::Float(v) => format!("number `{v}`"),
            TokenKind::Size(v) => format!("size of {v} bytes"),
            TokenKind::Duration(v) => format!("duration of {v}s"),
            TokenKind::String(s) => format!("string {s:?}"),
            TokenKind::Template(_) => "template".into(),
            TokenKind::Eof => "end of input".into(),
            other => format!("`{}`", punct_text(other)),
        }
    }
}

fn punct_text(kind: &TokenKind) -> &'static str {
    match kind {
        TokenKind::Eq => "=",
        TokenKind::EqEq => "==",
        TokenKind::NotEq => "!=",
        TokenKind::Lt => "<",
        TokenKind::LtEq => "<=",
        TokenKind::Gt => ">",
        TokenKind::GtEq => ">=",
        TokenKind::AndAnd => "&&",
        TokenKind::OrOr => "||",
        TokenKind::Bang => "!",
        TokenKind::Plus => "+",
        TokenKind::Minus => "-",
        TokenKind::Star => "*",
        TokenKind::Slash => "/",
        TokenKind::Dot => ".",
        TokenKind::Ellipsis => "...",
        TokenKind::Comma => ",",
        TokenKind::Colon => ":",
        TokenKind::Question => "?",
        TokenKind::Pipe => "|",
        TokenKind::At => "@",
        TokenKind::LParen => "(",
        TokenKind::RParen => ")",
        TokenKind::LBracket => "[",
        TokenKind::RBracket => "]",
        TokenKind::LBrace => "{",
        TokenKind::RBrace => "}",
        _ => "?",
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
}

pub fn tokenize(src: &str) -> Result<Vec<Token>, SyntaxError> {
    let mut lexer = Lexer { src, bytes: src.as_bytes(), i: 0, tokens: Vec::new() };
    while let Some(c) = lexer.next_start()? {
        lexer.token(c)?;
    }
    lexer.tokens.push(Token { kind: TokenKind::Eof, span: Span(lexer.i, lexer.i) });
    Ok(lexer.tokens)
}

/// Lexes a splice body starting at byte `start` (just after `${`) through its closing `}`,
/// which ends the returned tokens. Spans stay relative to the whole `src`.
pub fn tokenize_splice(src: &str, start: usize) -> Result<Vec<Token>, SyntaxError> {
    let mut lexer = Lexer { src, bytes: src.as_bytes(), i: start, tokens: Vec::new() };
    while let Some(c) = lexer.next_start()? {
        lexer.token(c)?;
        if lexer.tokens.last().is_some_and(|t| t.kind == TokenKind::RBrace) {
            return Ok(lexer.tokens);
        }
    }
    Err(SyntaxError::new("unterminated `${` splice", Span(start.saturating_sub(2), lexer.i)))
}

struct Lexer<'a> {
    src: &'a str,
    bytes: &'a [u8],
    i: usize,
    tokens: Vec<Token>,
}

impl Lexer<'_> {
    fn push(&mut self, kind: TokenKind, start: usize) {
        self.tokens.push(Token { kind, span: Span(start, self.i) });
    }

    fn peek(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.i + offset).copied()
    }

    fn next_start(&mut self) -> Result<Option<u8>, SyntaxError> {
        self.skip_trivia()?;
        Ok(self.peek(0))
    }

    fn skip_trivia(&mut self) -> Result<(), SyntaxError> {
        loop {
            match (self.peek(0), self.peek(1)) {
                (Some(b' ' | b'\t' | b'\n' | b'\x0c' | b'\r'), _) => self.i += 1,
                (Some(b'/'), Some(b'/')) => {
                    while self.peek(0).is_some_and(|b| b != b'\n' && b != b'\r') {
                        self.i += 1;
                    }
                }
                (Some(b'/'), Some(b'*')) => {
                    let start = self.i;
                    match self.src[start + 2..].find("*/") {
                        Some(end) => self.i = start + 2 + end + 2,
                        None => {
                            return Err(SyntaxError::new(
                                "unterminated block comment",
                                Span(start, self.bytes.len()),
                            ));
                        }
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    fn token(&mut self, c: u8) -> Result<(), SyntaxError> {
        let start = self.i;
        match c {
            b'"' => {
                let s = self.string()?;
                self.push(TokenKind::String(s), start);
            }
            b'`' => {
                let text = self.template()?;
                self.push(TokenKind::Template(text), start);
            }
            b'0'..=b'9' => {
                let kind = self.number()?;
                self.push(kind, start);
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                while self.peek(0).is_some_and(is_ident_byte) {
                    self.i += 1;
                }
                let word = &self.src[start..self.i];
                let kind = match KEYWORDS.iter().find(|(s, _)| *s == word) {
                    Some((_, k)) => TokenKind::Keyword(*k),
                    None => TokenKind::Ident(word.to_owned()),
                };
                self.push(kind, start);
            }
            _ => {
                let (kind, len) = self.punct(c, start)?;
                self.i += len;
                self.push(kind, start);
            }
        }
        Ok(())
    }

    fn punct(&self, c: u8, start: usize) -> Result<(TokenKind, usize), SyntaxError> {
        let next = self.peek(1);
        Ok(match (c, next) {
            (b'=', Some(b'=')) => (TokenKind::EqEq, 2),
            (b'=', _) => (TokenKind::Eq, 1),
            (b'!', Some(b'=')) => (TokenKind::NotEq, 2),
            (b'!', _) => (TokenKind::Bang, 1),
            (b'<', Some(b'=')) => (TokenKind::LtEq, 2),
            (b'<', _) => (TokenKind::Lt, 1),
            (b'>', Some(b'=')) => (TokenKind::GtEq, 2),
            (b'>', _) => (TokenKind::Gt, 1),
            (b'&', Some(b'&')) => (TokenKind::AndAnd, 2),
            (b'|', Some(b'|')) => (TokenKind::OrOr, 2),
            (b'|', _) => (TokenKind::Pipe, 1),
            (b'.', Some(b'.')) if self.peek(2) == Some(b'.') => (TokenKind::Ellipsis, 3),
            (b'.', _) => (TokenKind::Dot, 1),
            (b'+', _) => (TokenKind::Plus, 1),
            (b'-', _) => (TokenKind::Minus, 1),
            (b'*', _) => (TokenKind::Star, 1),
            (b'/', _) => (TokenKind::Slash, 1),
            (b',', _) => (TokenKind::Comma, 1),
            (b':', _) => (TokenKind::Colon, 1),
            (b'?', _) => (TokenKind::Question, 1),
            (b'@', _) => (TokenKind::At, 1),
            (b'(', _) => (TokenKind::LParen, 1),
            (b')', _) => (TokenKind::RParen, 1),
            (b'[', _) => (TokenKind::LBracket, 1),
            (b']', _) => (TokenKind::RBracket, 1),
            (b'{', _) => (TokenKind::LBrace, 1),
            (b'}', _) => (TokenKind::RBrace, 1),
            _ => {
                let ch = self.src[start..].chars().next().unwrap_or('?');
                return Err(SyntaxError::new(
                    format!("unexpected character `{}`", ch.escape_debug()),
                    Span(start, start + ch.len_utf8()),
                ));
            }
        })
    }

    /// A string decoded by JSON rules.
    fn string(&mut self) -> Result<String, SyntaxError> {
        let start = self.i;
        self.i += 1;
        let mut out = String::new();
        loop {
            let Some(c) = self.src[self.i..].chars().next() else {
                return Err(SyntaxError::new("unterminated string", Span(start, self.i)));
            };
            match c {
                '"' => {
                    self.i += 1;
                    return Ok(out);
                }
                '\\' => out.push(self.escape(start)?),
                '\0'..='\x1f' => {
                    return Err(SyntaxError::new(
                        format!("control character `{}` in string; use an escape", c.escape_debug()),
                        Span(self.i, self.i + 1),
                    ));
                }
                c => {
                    self.i += c.len_utf8();
                    out.push(c);
                }
            }
        }
    }

    fn escape(&mut self, string_start: usize) -> Result<char, SyntaxError> {
        let esc_start = self.i;
        self.i += 1;
        let simple = match self.peek(0) {
            Some(b'"') => '"',
            Some(b'\\') => '\\',
            Some(b'/') => '/',
            Some(b'b') => '\u{8}',
            Some(b'f') => '\u{c}',
            Some(b'n') => '\n',
            Some(b'r') => '\r',
            Some(b't') => '\t',
            Some(b'u') => {
                self.i += 1;
                let high = self.hex4(esc_start)?;
                return match high {
                    0xD800..=0xDBFF => {
                        if self.peek(0) != Some(b'\\') || self.peek(1) != Some(b'u') {
                            return Err(lone_surrogate(esc_start, self.i));
                        }
                        self.i += 2;
                        let low = self.hex4(esc_start)?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err(lone_surrogate(esc_start, self.i));
                        }
                        let code = 0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00);
                        char::from_u32(code).ok_or_else(|| lone_surrogate(esc_start, self.i))
                    }
                    _ => char::from_u32(high).ok_or_else(|| lone_surrogate(esc_start, self.i)),
                };
            }
            Some(_) => {
                let ch = self.src[self.i..].chars().next().unwrap_or('?');
                return Err(SyntaxError::new(
                    format!("unknown escape `\\{}`", ch.escape_debug()),
                    Span(esc_start, self.i + ch.len_utf8()),
                ));
            }
            None => return Err(SyntaxError::new("unterminated string", Span(string_start, self.i))),
        };
        self.i += 1;
        Ok(simple)
    }

    fn hex4(&mut self, esc_start: usize) -> Result<u32, SyntaxError> {
        let digits = self.bytes.get(self.i..self.i + 4).filter(|d| d.iter().all(u8::is_ascii_hexdigit));
        let Some(digits) = digits else {
            let end = (self.i + 4).min(self.bytes.len());
            return Err(SyntaxError::new("`\\u` needs four hex digits", Span(esc_start, end)));
        };
        let value = digits.iter().fold(0, |acc, &d| acc * 16 + char::from(d).to_digit(16).unwrap_or(0));
        self.i += 4;
        Ok(value)
    }

    /// A template's raw text; a backslash keeps the next character from closing it.
    fn template(&mut self) -> Result<String, SyntaxError> {
        let start = self.i;
        self.i += 1;
        loop {
            match self.peek(0) {
                Some(b'`') => {
                    let text = self.src[start + 1..self.i].to_owned();
                    self.i += 1;
                    return Ok(text);
                }
                Some(b'\\') => {
                    self.i += 1;
                    if let Some(c) = self.src[self.i..].chars().next() {
                        self.i += c.len_utf8();
                    }
                }
                Some(_) => self.i += 1,
                None => return Err(SyntaxError::new("unterminated template", Span(start, self.i))),
            }
        }
    }

    /// Digits with single `_` separators between them; returns whether any were read.
    fn digits(&mut self) -> Result<bool, SyntaxError> {
        let start = self.i;
        while self.peek(0).is_some_and(|b| b.is_ascii_digit()) {
            self.i += 1;
            if self.peek(0) == Some(b'_') {
                self.i += 1;
                if !self.peek(0).is_some_and(|b| b.is_ascii_digit()) {
                    return Err(SyntaxError::new(
                        "`_` must sit between two digits",
                        Span(self.i - 1, self.i),
                    ));
                }
            }
        }
        Ok(self.i > start)
    }

    fn number(&mut self) -> Result<TokenKind, SyntaxError> {
        let start = self.i;
        self.digits()?;
        let mut fraction = false;
        let mut exponent = false;
        if self.peek(0) == Some(b'.') && self.peek(1).is_some_and(|b| b.is_ascii_digit()) {
            fraction = true;
            self.i += 1;
            self.digits()?;
        }
        if matches!(self.peek(0), Some(b'e' | b'E')) {
            exponent = true;
            self.i += 1;
            if matches!(self.peek(0), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !self.digits()? {
                return Err(SyntaxError::new("exponent needs digits", Span(start, self.i)));
            }
        }
        let text: String = self.src[start..self.i].chars().filter(|&c| c != '_').collect();
        let unit_start = self.i;
        while self.peek(0).is_some_and(is_ident_byte) {
            self.i += 1;
        }
        let unit = &self.src[unit_start..self.i];
        let span = Span(start, self.i);
        let float = |text: &str| {
            text.parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| SyntaxError::new("number out of range", span))
        };
        let seconds = |scale: f64| {
            let v = float(&text)? * scale;
            if v.is_finite() {
                Ok(TokenKind::Duration(v))
            } else {
                Err(SyntaxError::new("duration out of range", span))
            }
        };
        let bytes = |scale: u64| {
            if exponent {
                return Err(SyntaxError::new("a size takes no exponent", span));
            }
            let out_of_range = || SyntaxError::new("size out of range", span);
            if !fraction {
                let whole: u64 = text.parse().map_err(|_| out_of_range())?;
                return whole
                    .checked_mul(scale)
                    .filter(|&b| b <= i64::MAX as u64)
                    .map(TokenKind::Size)
                    .ok_or_else(out_of_range);
            }
            let b = (float(&text)? * scale as f64).round();
            if b < i64::MAX as f64 { Ok(TokenKind::Size(b as u64)) } else { Err(out_of_range()) }
        };
        match unit {
            "" if fraction || exponent => float(&text).map(TokenKind::Float),
            "" => text
                .parse::<u64>()
                .ok()
                .filter(|&v| v <= 1 << 63)
                .map(TokenKind::Int)
                .ok_or_else(|| SyntaxError::new("integer out of range", span)),
            "ms" => seconds(0.001),
            "s" => seconds(1.0),
            "m" => seconds(60.0),
            "h" => seconds(3600.0),
            "KB" => bytes(1 << 10),
            "MB" => bytes(1 << 20),
            "GB" => bytes(1 << 30),
            other => Err(SyntaxError::new(
                format!("unknown unit `{other}` (expected ms, s, m, h, KB, MB or GB)"),
                Span(unit_start, self.i),
            )),
        }
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn lone_surrogate(start: usize, end: usize) -> SyntaxError {
    SyntaxError::new("`\\u` escape is an unpaired surrogate", Span(start, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(src: &str) -> Vec<TokenKind> {
        tokenize(src).unwrap().into_iter().map(|t| t.kind).collect()
    }

    fn err(src: &str) -> String {
        tokenize(src).unwrap_err().message
    }

    #[test]
    fn keywords_and_identifiers() {
        use TokenKind::*;
        assert_eq!(
            kinds("let words = seed extend"),
            vec![
                Keyword(super::Keyword::Let),
                Ident("words".into()),
                Eq,
                Ident("seed".into()),
                Keyword(super::Keyword::Extend),
                Eof
            ]
        );
        assert_eq!(
            kinds("key pkg stream broadcast latest secret")[..6],
            [
                Keyword(super::Keyword::Key),
                Keyword(super::Keyword::Pkg),
                Keyword(super::Keyword::Stream),
                Keyword(super::Keyword::Broadcast),
                Keyword(super::Keyword::Latest),
                Keyword(super::Keyword::Secret),
            ]
        );
        assert_eq!(
            kinds("store disk pick omit group cogroup all by and _id int Any")[..12],
            ["store", "disk", "pick", "omit", "group", "cogroup", "all", "by", "and", "_id", "int", "Any"]
                .map(|s| Ident(s.into()))
        );
        assert!(is_reserved("tensor") && is_reserved("key") && is_reserved("Any"));
        assert!(!is_reserved("store") && !is_reserved("any"));
    }

    #[test]
    fn numbers_and_units() {
        use TokenKind::*;
        assert_eq!(
            kinds("1_000 0.45 3e-4 2E+2 64KB 1.5GB 24GB 500ms 1.5s 5m 2h 1e3ms"),
            vec![
                Int(1000),
                Float(0.45),
                Float(3e-4),
                Float(200.0),
                Size(64 << 10),
                Size(3 << 29),
                Size(24 << 30),
                Duration(0.5),
                Duration(1.5),
                Duration(300.0),
                Duration(7200.0),
                Duration(1.0),
                Eof
            ]
        );
        assert_eq!(kinds("9223372036854775808")[0], Int(1 << 63));
        assert_eq!(kinds("1.x")[..3], [Int(1), Dot, Ident("x".into())]);
        assert!(err("12parsecs").contains("unknown unit `parsecs`"));
        assert!(err("5min").contains("unknown unit `min`"));
        assert!(err("64B").contains("unknown unit `B`"));
        assert!(err("1TB").contains("unknown unit `TB`"));
        assert!(err("1e3KB").contains("no exponent"));
        assert!(err("1_").contains("between two digits"));
        assert!(err("1__0").contains("between two digits"));
        assert!(err("1e").contains("exponent needs digits"));
        assert!(err("1e999").contains("out of range"));
        assert!(err("9223372036854775809").contains("out of range"));
        assert!(err("8589934592GB").contains("size out of range"));
    }

    #[test]
    fn operators() {
        use TokenKind::*;
        assert_eq!(
            kinds("== != <= >= < > && || ! ... . | ? @ : - { }"),
            vec![
                EqEq, NotEq, LtEq, GtEq, Lt, Gt, AndAnd, OrOr, Bang, Ellipsis, Dot, Pipe, Question, At,
                Colon, Minus, LBrace, RBrace, Eof
            ]
        );
        assert!(err("a & b").contains("unexpected character `&`"));
        assert!(err("$x").contains("unexpected character `$`"));
    }

    #[test]
    fn strings_use_json_escapes() {
        use TokenKind::*;
        assert_eq!(kinds(r#""a\"b\n\/\b\f\té🦆""#), vec![String("a\"b\n/\u{8}\u{c}\té🦆".into()), Eof]);
        assert!(err("\"open").contains("unterminated string"));
        assert!(err(r#""\q""#).contains("unknown escape `\\q`"));
        assert!(err(r#""\0""#).contains("unknown escape `\\0`"));
        assert!(err(r#""\u12""#).contains("four hex digits"));
        assert!(err(r#""\ud83e""#).contains("unpaired surrogate"));
        assert!(err(r#""\udd86""#).contains("unpaired surrogate"));
        assert!(err("\"two\nlines\"").contains("control character"));
    }

    #[test]
    fn trivia() {
        use TokenKind::*;
        assert_eq!(kinds("// line\r x /* block\n */\x0c y"), vec![Ident("x".into()), Ident("y".into()), Eof]);
        assert_eq!(kinds("/* a /* b */ c")[..1], [Ident("c".into())]);
        assert!(err("/* open").contains("unterminated block comment"));
        assert!(err("# note").contains("unexpected character `#`"));
    }

    #[test]
    fn templates_are_one_raw_token() {
        use TokenKind::*;
        assert_eq!(
            kinds(r"sql`SELECT '${x}', ${a.b} \` -- ${ {k: 1} }` x"),
            vec![
                Keyword(super::Keyword::Sql),
                Template(r"SELECT '${x}', ${a.b} \` -- ${ {k: 1} }".into()),
                Ident("x".into()),
                Eof
            ]
        );
        assert!(err(r#"sql`${"`"}`"#).contains("unterminated string"));
        assert!(err("sql`open").contains("unterminated template"));
        assert!(err(r"sql`open\`").contains("unterminated template"));
    }

    #[test]
    fn splices_lex_through_their_closing_brace() {
        use TokenKind::*;
        let src = r#"WHERE a = ${ t.col /* c */ } AND b = ${"x}"} OR ${-2KB}"#;
        let at = |n: usize| src.match_indices("${").nth(n).map(|(i, _)| i + 2).unwrap();
        let kinds = |n| tokenize_splice(src, at(n)).unwrap().into_iter().map(|t| t.kind).collect::<Vec<_>>();
        assert_eq!(kinds(0), vec![Ident("t".into()), Dot, Ident("col".into()), RBrace]);
        assert_eq!(kinds(1), vec![String("x}".into()), RBrace]);
        assert_eq!(kinds(2), vec![Minus, Size(2048), RBrace]);
        let first = tokenize_splice(src, at(0)).unwrap();
        assert_eq!(&src[first[0].span.0..first[0].span.1], "t");
        assert!(tokenize_splice("${ a", 2).unwrap_err().message.contains("unterminated `${` splice"));
    }

    #[test]
    fn spans_are_byte_ranges() {
        let tokens = tokenize("let x = \"é\"").unwrap();
        let spans: Vec<Span> = tokens.iter().map(|t| t.span).collect();
        assert_eq!(spans, vec![Span(0, 3), Span(4, 5), Span(6, 7), Span(8, 12), Span(12, 12)]);
        assert!(err("let é = 1").contains("unexpected character `é`"));
    }

    #[test]
    fn reference_project_tokenizes() {
        for (name, src) in [
            ("pipeline.tlane", include_str!("../../../examples/pipeline.tlane")),
            ("types.tlane", include_str!("../../../examples/types.tlane")),
            ("review.tlane", include_str!("../../../examples/review.tlane")),
            ("reports.tlane", include_str!("../../../examples/reports.tlane")),
            ("models/bge.tlane", include_str!("../../../examples/models/bge.tlane")),
            ("models/compact.tlane", include_str!("../../../examples/models/compact.tlane")),
        ] {
            if let Err(e) = tokenize(src) {
                panic!("{name}:\n{}", e.format(src));
            }
        }
    }
}
