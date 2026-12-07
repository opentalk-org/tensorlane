//! Lexer for `.lane` v1 source files with exact line/column spans.

use crate::ast::Span;
use thiserror::Error;

/// Lexer error with source location.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("lex error at {}:{}: {msg}", span.line, span.col)]
pub struct LexError {
    pub span: Span,
    pub msg: String,
}

impl LexError {
    fn new(span: Span, msg: impl Into<String>) -> Self {
        Self { span, msg: msg.into() }
    }
}

/// Raw piece of a backtick SQL template before `${...}` expressions are parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawSqlPart {
    Text(String),
    Interp(String, Span),
}

/// Token kind produced by [`lex`].
#[derive(Clone, Debug, PartialEq)]
pub enum TokenKind {
    Project,
    From,
    Import,
    As,
    Let,
    Op,
    Vars,
    Fn,
    Return,
    Loop,
    Actor,
    Sql,
    Stream,
    Tune,
    Storage,
    Worker,
    Run,
    Type,
    True,
    False,
    None,
    Eq,
    TildeEq,
    DollarEq,
    DollarTildeEq,
    Colon,
    Dot,
    DotDotDot,
    Comma,
    Semi,
    Question,
    Pipe,
    LParen,
    RParen,
    LBrace,
    RBrace,
    LBracket,
    RBracket,
    At,
    Star,
    Plus,
    Minus,
    Slash,
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    DurationMs(u64),
    SizeBytes(u64),
    SqlTemplate(Vec<RawSqlPart>),
    Eof,
}

const KEYWORDS: &[(&str, TokenKind)] = &[
    ("project", TokenKind::Project),
    ("from", TokenKind::From),
    ("import", TokenKind::Import),
    ("as", TokenKind::As),
    ("let", TokenKind::Let),
    ("op", TokenKind::Op),
    ("vars", TokenKind::Vars),
    ("fn", TokenKind::Fn),
    ("return", TokenKind::Return),
    ("loop", TokenKind::Loop),
    ("actor", TokenKind::Actor),
    ("sql", TokenKind::Sql),
    ("stream", TokenKind::Stream),
    ("tune", TokenKind::Tune),
    ("storage", TokenKind::Storage),
    ("worker", TokenKind::Worker),
    ("run", TokenKind::Run),
    ("type", TokenKind::Type),
    ("true", TokenKind::True),
    ("false", TokenKind::False),
    ("none", TokenKind::None),
];

impl TokenKind {
    /// If this token is an identifier or keyword usable as a field/kwarg/column name, return it.
    pub fn as_name(&self) -> Option<&str> {
        if let Self::Ident(s) = self {
            return Some(s.as_str());
        }
        KEYWORDS.iter().find_map(|(k, v)| (v == self).then_some(*k))
    }
}

/// A single token with its source span.
#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
}

/// Tokenize `.tlane`/`.trun`/`.tvar` source text into a `Vec<Token>` ending with `TokenKind::Eof`.
pub fn lex(src: &str) -> Result<Vec<Token>, LexError> {
    lex_with_offset(src, 1, 1, 0)
}
/// Tokenize a slice of source starting at an explicit line/column/byte offset.
pub fn lex_with_offset(
    src: &str,
    line: usize,
    col: usize,
    base_offset: usize,
) -> Result<Vec<Token>, LexError> {
    Lexer { src: src.as_bytes(), pos: 0, line, col, base_offset }.run()
}
struct Lexer<'a> {
    src: &'a [u8],
    pos: usize,
    line: usize,
    col: usize,
    base_offset: usize,
}

impl<'a> Lexer<'a> {
    fn peek(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }
    fn peek2(&self) -> Option<u8> {
        self.src.get(self.pos + 1).copied()
    }
    fn here(&self) -> (usize, usize, usize) {
        (self.line, self.col, self.base_offset + self.pos)
    }
    fn span_from(&self, s: (usize, usize, usize)) -> Span {
        Span::new(s.0, s.1, s.2, self.base_offset + self.pos)
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        (self.line, self.col) = if b == b'\n' { (self.line + 1, 1) } else { (self.line, self.col + 1) };
        Some(b)
    }
    fn push_utf8(&mut self, out: &mut String) {
        let start = self.pos;
        self.bump();
        while self.pos < self.src.len() && (self.src[self.pos] & 0xC0) == 0x80 {
            self.pos += 1;
        }
        if let Ok(s) = std::str::from_utf8(&self.src[start..self.pos]) {
            out.push_str(s);
        }
    }
    fn run(&mut self) -> Result<Vec<Token>, LexError> {
        let mut tokens = Vec::new();
        loop {
            self.skip_ws_and_comments()?;
            let start = self.here();
            let Some(b) = self.peek() else {
                tokens.push(Token { kind: TokenKind::Eof, span: self.span_from(start) });
                return Ok(tokens);
            };
            let kind = match (b, self.peek2()) {
                (b'"', _) => TokenKind::Str(self.lex_string(start)?),
                (b'`', _) => TokenKind::SqlTemplate(self.lex_sql_template(start)?),
                (b'0'..=b'9', _) => self.lex_number(start)?,
                (c, _) if c.is_ascii_alphabetic() || c == b'_' => self.lex_ident(),
                (b'$', Some(b'~')) if self.src.get(self.pos + 2) == Some(&b'=') => {
                    self.bump();
                    self.two(TokenKind::DollarTildeEq)
                }
                (b'~', Some(b'=')) => self.two(TokenKind::TildeEq),
                (b'$', Some(b'=')) => self.two(TokenKind::DollarEq),
                (b'.', Some(b'.')) if self.src.get(self.pos + 2) == Some(&b'.') => {
                    self.bump();
                    self.two(TokenKind::DotDotDot)
                }
                _ => self.lex_punct(start)?,
            };
            tokens.push(Token { kind, span: self.span_from(start) });
        }
    }

    fn two(&mut self, k: TokenKind) -> TokenKind {
        self.bump();
        self.bump();
        k
    }
    fn skip_ws_and_comments(&mut self) -> Result<(), LexError> {
        loop {
            self.eat_while(|b| b.is_ascii_whitespace());
            let prev_path = self.pos > 0
                && (self.src[self.pos - 1].is_ascii_alphanumeric()
                    || matches!(self.src[self.pos - 1], b'_' | b'.'));
            match (self.peek(), self.peek2()) {
                (Some(b'/'), Some(b'/')) | (Some(b'#'), _) => self.eat_while(|b| b != b'\n'),
                (Some(b'/'), Some(b'*')) if !prev_path => {
                    let start = self.here();
                    self.two(TokenKind::Eof);
                    while let Some(b) = self.bump() {
                        if b == b'*' && self.peek() == Some(b'/') {
                            self.bump();
                            return self.skip_ws_and_comments();
                        }
                    }
                    return Err(LexError::new(self.span_from(start), "unterminated block comment"));
                }
                _ => return Ok(()),
            }
        }
    }
    fn lex_punct(&mut self, start: (usize, usize, usize)) -> Result<TokenKind, LexError> {
        let c = self.bump().unwrap();
        Ok(match c {
            b'=' => TokenKind::Eq,
            b':' => TokenKind::Colon,
            b'.' => TokenKind::Dot,
            b',' => TokenKind::Comma,
            b';' => TokenKind::Semi,
            b'?' => TokenKind::Question,
            b'|' => TokenKind::Pipe,
            b'(' => TokenKind::LParen,
            b')' => TokenKind::RParen,
            b'{' => TokenKind::LBrace,
            b'}' => TokenKind::RBrace,
            b'[' => TokenKind::LBracket,
            b']' => TokenKind::RBracket,
            b'@' => TokenKind::At,
            b'*' => TokenKind::Star,
            b'+' => TokenKind::Plus,
            b'-' => TokenKind::Minus,
            b'/' => TokenKind::Slash,
            _ => return Err(LexError::new(self.span_from(start), format!("unexpected '{}'", c as char))),
        })
    }
    fn eat_while(&mut self, pred: impl Fn(u8) -> bool) {
        while self.peek().is_some_and(&pred) {
            self.bump();
        }
    }
    fn lex_string(&mut self, start: (usize, usize, usize)) -> Result<String, LexError> {
        self.bump();
        let mut out = String::new();
        while let Some(b) = self.peek() {
            if b == b'"' {
                self.bump();
                return Ok(out);
            }
            if b == b'\\' {
                self.bump();
                let esc =
                    self.bump().ok_or_else(|| LexError::new(self.span_from(start), "unterminated escape"))?;
                let ch = match esc {
                    b'"' => '"',
                    b'\\' => '\\',
                    b'n' => '\n',
                    b'r' => '\r',
                    b't' => '\t',
                    c => {
                        out.push('\\');
                        c as char
                    }
                };
                out.push(ch);
            } else {
                self.push_utf8(&mut out);
            }
        }
        Err(LexError::new(self.span_from(start), "unterminated string literal"))
    }
    fn lex_sql_template(&mut self, start: (usize, usize, usize)) -> Result<Vec<RawSqlPart>, LexError> {
        self.bump();
        let (mut parts, mut text) = (Vec::new(), String::new());
        while let Some(b) = self.peek() {
            if b == b'`' {
                self.bump();
                if !text.is_empty() {
                    parts.push(RawSqlPart::Text(text));
                }
                return Ok(parts);
            }
            if b == b'$' && self.peek2() == Some(b'{') {
                if !text.is_empty() {
                    parts.push(RawSqlPart::Text(std::mem::take(&mut text)));
                }
                self.two(TokenKind::Eof);
                parts.push(self.lex_sql_interp()?);
            } else {
                self.push_utf8(&mut text);
            }
        }
        Err(LexError::new(self.span_from(start), "unterminated SQL template string"))
    }

    fn lex_sql_interp(&mut self) -> Result<RawSqlPart, LexError> {
        let (start, body_start, mut depth, mut quote) = (self.here(), self.pos, 1usize, 0u8);
        while let Some(c) = self.peek() {
            if quote != 0 {
                self.bump();
                if quote == b'"' && c == b'\\' {
                    self.bump();
                } else if c == quote {
                    quote = 0;
                }
            } else if c == b'"' || c == b'\'' {
                quote = c;
                self.bump();
            } else if c == b'{' {
                depth += 1;
                self.bump();
            } else if c == b'}' && depth == 1 {
                let (span, raw) = (
                    self.span_from(start),
                    std::str::from_utf8(&self.src[body_start..self.pos]).unwrap_or_default(),
                );
                self.bump();
                return Ok(RawSqlPart::Interp(raw.into(), span));
            } else {
                depth -= usize::from(c == b'}');
                self.bump();
            }
        }
        Err(LexError::new(self.span_from(start), "unterminated `${...}` in SQL template"))
    }

    fn lex_number(&mut self, start: (usize, usize, usize)) -> Result<TokenKind, LexError> {
        let num_start = self.pos;
        self.eat_while(|b| b.is_ascii_digit() || b == b'_');
        let mut is_float = false;
        if self.peek() == Some(b'.') && self.peek2().is_some_and(|b| b.is_ascii_digit()) {
            is_float = true;
            self.bump();
            self.eat_while(|b| b.is_ascii_digit() || b == b'_');
        }
        if matches!(self.peek(), Some(b'e' | b'E')) && matches!(self.peek2(), Some(b'0'..=b'9' | b'+' | b'-'))
        {
            is_float = true;
            self.bump();
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.bump();
            }
            self.eat_while(|b| b.is_ascii_digit());
        }
        let s = std::str::from_utf8(&self.src[num_start..self.pos]).unwrap().replace('_', "");
        let span = self.span_from(start);
        if !is_float && self.peek().is_some_and(|b| b.is_ascii_alphabetic()) {
            let suf = self.pos;
            self.eat_while(|b| b.is_ascii_alphabetic());
            let v: u64 = s.parse().map_err(|_| LexError::new(span, "invalid integer literal"))?;
            return parse_unit(v, std::str::from_utf8(&self.src[suf..self.pos]).unwrap(), span);
        }
        if is_float {
            s.parse().map(TokenKind::Float).map_err(|_| LexError::new(span, "invalid float"))
        } else {
            s.parse().map(TokenKind::Int).map_err(|_| LexError::new(span, "invalid integer"))
        }
    }

    fn lex_ident(&mut self) -> TokenKind {
        let start = self.pos;
        self.eat_while(|c| c.is_ascii_alphanumeric() || c == b'_');
        let s = std::str::from_utf8(&self.src[start..self.pos]).unwrap();
        KEYWORDS
            .iter()
            .find_map(|(k, v)| (*k == s).then(|| v.clone()))
            .unwrap_or_else(|| TokenKind::Ident(s.into()))
    }
}

fn parse_unit(v: u64, unit: &str, span: Span) -> Result<TokenKind, LexError> {
    let dur = [("ms", 1), ("s", 1_000), ("m", 60_000), ("h", 3_600_000)];
    let sz = [("B", 1), ("KB", 1 << 10), ("MB", 1 << 20), ("GB", 1 << 30), ("TB", 1 << 40)];
    if let Some((_, m)) = dur.iter().find(|(u, _)| *u == unit) {
        return Ok(TokenKind::DurationMs(v.saturating_mul(*m)));
    }
    if let Some((_, m)) = sz.iter().find(|(u, _)| *u == unit) {
        return Ok(TokenKind::SizeBytes(v.saturating_mul(*m)));
    }
    Err(LexError::new(span, format!("unknown unit '{unit}'")))
}
