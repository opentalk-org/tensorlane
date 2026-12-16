use crate::error::{Span, SyntaxError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keyword {
    Let,
    External,
    Fn,
    Return,
    Import,
    From,
    As,
    Op,
    Actor,
    Type,
    Loop,
    Until,
    Tune,
    Extend,
    Temp,
    Deterministic,
    Sql,
    True,
    False,
    None,
}

const KEYWORDS: &[(&str, Keyword)] = &[
    ("let", Keyword::Let),
    ("external", Keyword::External),
    ("fn", Keyword::Fn),
    ("return", Keyword::Return),
    ("import", Keyword::Import),
    ("from", Keyword::From),
    ("as", Keyword::As),
    ("op", Keyword::Op),
    ("actor", Keyword::Actor),
    ("type", Keyword::Type),
    ("loop", Keyword::Loop),
    ("until", Keyword::Until),
    ("tune", Keyword::Tune),
    ("extend", Keyword::Extend),
    ("temp", Keyword::Temp),
    ("deterministic", Keyword::Deterministic),
    ("sql", Keyword::Sql),
    ("true", Keyword::True),
    ("false", Keyword::False),
    ("none", Keyword::None),
];

impl Keyword {
    pub fn as_str(self) -> &'static str {
        KEYWORDS.iter().find(|(_, k)| *k == self).map_or("", |(s, _)| s)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    Keyword(Keyword),
    Ident(String),
    Int(u64),
    Float(f64),
    /// A size literal (`64KB`), in bytes.
    Size(u64),
    /// A duration literal (`500ms`, `2h`), in milliseconds.
    Duration(u64),
    String(String),
    /// The opening backtick of a template (`` sql`…` ``).
    TemplateStart,
    /// Raw template text between the backticks and `${…}` interpolations.
    TemplateText(String),
    /// `${` inside a template.
    InterpStart,
    /// The `}` closing an interpolation.
    InterpEnd,
    /// The closing backtick of a template.
    TemplateEnd,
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
            TokenKind::Size(v) => format!("size `{v}B`"),
            TokenKind::Duration(v) => format!("duration `{v}ms`"),
            TokenKind::String(s) => format!("string \"{s}\""),
            TokenKind::TemplateStart | TokenKind::TemplateEnd => "`` ` ``".into(),
            TokenKind::TemplateText(_) => "template text".into(),
            TokenKind::InterpStart => "`${`".into(),
            TokenKind::InterpEnd => "`}`".into(),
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

/// Where the lexer is: in code, in a template's text, or in an interpolation's code with the
/// number of `{` opened inside it.
enum Mode {
    Template { start: usize },
    Interp { start: usize, depth: usize },
}

pub fn tokenize(src: &str) -> Result<Vec<Token>, SyntaxError> {
    Lexer { src, bytes: src.as_bytes(), i: 0, tokens: Vec::new(), modes: Vec::new() }.run()
}

struct Lexer<'a> {
    src: &'a str,
    bytes: &'a [u8],
    i: usize,
    tokens: Vec<Token>,
    modes: Vec<Mode>,
}

impl Lexer<'_> {
    fn run(mut self) -> Result<Vec<Token>, SyntaxError> {
        loop {
            if let Some(Mode::Template { start }) = self.modes.last() {
                let start = *start;
                self.template_text(start)?;
                continue;
            }
            self.skip_trivia()?;
            let Some(&c) = self.bytes.get(self.i) else { break };
            self.token(c)?;
        }
        if let Some(mode) = self.modes.last() {
            let (msg, start) = match mode {
                Mode::Template { start } => ("unterminated template", *start),
                Mode::Interp { start, .. } => ("unterminated `${` interpolation", *start),
            };
            return Err(SyntaxError::new(msg, Span(start, self.bytes.len())));
        }
        self.tokens.push(Token { kind: TokenKind::Eof, span: Span(self.i, self.i) });
        Ok(self.tokens)
    }

    fn push(&mut self, kind: TokenKind, start: usize) {
        self.tokens.push(Token { kind, span: Span(start, self.i) });
    }

    fn peek(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.i + offset).copied()
    }

    fn skip_trivia(&mut self) -> Result<(), SyntaxError> {
        loop {
            match (self.peek(0), self.peek(1)) {
                (Some(b' ' | b'\t' | b'\r' | b'\n'), _) => self.i += 1,
                (Some(b'/'), Some(b'/')) => {
                    while self.peek(0).is_some_and(|b| b != b'\n') {
                        self.i += 1;
                    }
                }
                (Some(b'/'), Some(b'*')) => {
                    let start = self.i;
                    self.i += 2;
                    loop {
                        match (self.peek(0), self.peek(1)) {
                            (Some(b'*'), Some(b'/')) => {
                                self.i += 2;
                                break;
                            }
                            (Some(_), _) => self.i += 1,
                            (None, _) => {
                                return Err(SyntaxError::new(
                                    "unterminated block comment",
                                    Span(start, self.i),
                                ));
                            }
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
                self.i += 1;
                self.push(TokenKind::TemplateStart, start);
                self.modes.push(Mode::Template { start });
            }
            b'0'..=b'9' => {
                let kind = self.number()?;
                self.push(kind, start);
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                while self.peek(0).is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    self.i += 1;
                }
                let word = &self.src[start..self.i];
                let kind = match KEYWORDS.iter().find(|(s, _)| *s == word) {
                    Some((_, k)) => TokenKind::Keyword(*k),
                    None => TokenKind::Ident(word.to_owned()),
                };
                self.push(kind, start);
            }
            b'{' => {
                if let Some(Mode::Interp { depth, .. }) = self.modes.last_mut() {
                    *depth += 1;
                }
                self.i += 1;
                self.push(TokenKind::LBrace, start);
            }
            b'}' => {
                self.i += 1;
                match self.modes.last_mut() {
                    Some(Mode::Interp { depth: 0, .. }) => {
                        self.modes.pop();
                        self.push(TokenKind::InterpEnd, start);
                    }
                    Some(Mode::Interp { depth, .. }) => {
                        *depth -= 1;
                        self.push(TokenKind::RBrace, start);
                    }
                    _ => self.push(TokenKind::RBrace, start),
                }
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
            _ => {
                let ch = self.src[start..].chars().next().unwrap_or('?');
                return Err(SyntaxError::new(
                    format!("unexpected character `{ch}`"),
                    Span(start, start + ch.len_utf8()),
                ));
            }
        })
    }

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
                '\\' => {
                    let esc_start = self.i;
                    self.i += 1;
                    let esc = match self.peek(0) {
                        Some(b'"') => '"',
                        Some(b'\\') => '\\',
                        Some(b'n') => '\n',
                        Some(b'r') => '\r',
                        Some(b't') => '\t',
                        Some(b'0') => '\0',
                        Some(_) => {
                            let ch = self.src[self.i..].chars().next().unwrap_or('?');
                            return Err(SyntaxError::new(
                                format!("unknown escape `\\{ch}`"),
                                Span(esc_start, self.i + ch.len_utf8()),
                            ));
                        }
                        None => {
                            return Err(SyntaxError::new("unterminated string", Span(start, self.i)));
                        }
                    };
                    self.i += 1;
                    out.push(esc);
                }
                c => {
                    self.i += c.len_utf8();
                    out.push(c);
                }
            }
        }
    }

    /// Template text up to the closing backtick or the next `${`.
    fn template_text(&mut self, template_start: usize) -> Result<(), SyntaxError> {
        let start = self.i;
        loop {
            match (self.peek(0), self.peek(1)) {
                (Some(b'`'), _) => {
                    self.flush_text(start);
                    let close = self.i;
                    self.i += 1;
                    self.push(TokenKind::TemplateEnd, close);
                    self.modes.pop();
                    return Ok(());
                }
                (Some(b'$'), Some(b'{')) => {
                    self.flush_text(start);
                    let open = self.i;
                    self.i += 2;
                    self.push(TokenKind::InterpStart, open);
                    self.modes.push(Mode::Interp { start: open, depth: 0 });
                    return Ok(());
                }
                (Some(_), _) => self.i += 1,
                (None, _) => {
                    return Err(SyntaxError::new("unterminated template", Span(template_start, self.i)));
                }
            }
        }
    }

    fn flush_text(&mut self, start: usize) {
        if self.i > start {
            let text = self.src[start..self.i].to_owned();
            self.tokens.push(Token { kind: TokenKind::TemplateText(text), span: Span(start, self.i) });
        }
    }

    fn number(&mut self) -> Result<TokenKind, SyntaxError> {
        let start = self.i;
        let digits = |l: &mut Self| {
            while l.peek(0).is_some_and(|b| b.is_ascii_digit() || b == b'_') {
                l.i += 1;
            }
        };
        digits(self);
        let mut float = false;
        if self.peek(0) == Some(b'.') && self.peek(1).is_some_and(|b| b.is_ascii_digit()) {
            float = true;
            self.i += 1;
            digits(self);
        }
        let exp_digit = |b: Option<u8>| b.is_some_and(|b| b.is_ascii_digit());
        if matches!(self.peek(0), Some(b'e' | b'E'))
            && (exp_digit(self.peek(1))
                || (matches!(self.peek(1), Some(b'+' | b'-')) && exp_digit(self.peek(2))))
        {
            float = true;
            self.i += 2;
            digits(self);
        }
        let text: String = self.src[start..self.i].chars().filter(|&c| c != '_').collect();
        let unit_start = self.i;
        while self.peek(0).is_some_and(|b| b.is_ascii_alphabetic()) {
            self.i += 1;
        }
        let unit = &self.src[unit_start..self.i];
        let span = Span(start, self.i);
        if float {
            if !unit.is_empty() {
                return Err(SyntaxError::new(format!("unit `{unit}` needs a whole number"), span));
            }
            return text.parse().map(TokenKind::Float).map_err(|_| SyntaxError::new("invalid number", span));
        }
        let value: u64 =
            text.parse().map_err(|_| SyntaxError::new("integer out of range", Span(start, unit_start)))?;
        let scaled = |factor: u64| {
            value.checked_mul(factor).ok_or_else(|| SyntaxError::new("literal out of range", span))
        };
        Ok(match unit {
            "" => TokenKind::Int(value),
            "B" => TokenKind::Size(value),
            "KB" => TokenKind::Size(scaled(1 << 10)?),
            "MB" => TokenKind::Size(scaled(1 << 20)?),
            "GB" => TokenKind::Size(scaled(1 << 30)?),
            "TB" => TokenKind::Size(scaled(1 << 40)?),
            "ms" => TokenKind::Duration(value),
            "s" => TokenKind::Duration(scaled(1_000)?),
            "m" => TokenKind::Duration(scaled(60_000)?),
            "h" => TokenKind::Duration(scaled(3_600_000)?),
            other => {
                return Err(SyntaxError::new(
                    format!("unknown unit `{other}` (expected B, KB, MB, GB, TB, ms, s, m or h)"),
                    Span(unit_start, self.i),
                ));
            }
        })
    }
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
            kinds("external gold_eval")[..2],
            [Keyword(super::Keyword::External), Ident("gold_eval".into())]
        );
        assert_eq!(
            kinds("key pkg stream")[..3],
            [Ident("key".into()), Ident("pkg".into()), Ident("stream".into())]
        );
    }

    #[test]
    fn numbers_and_units() {
        use TokenKind::*;
        assert_eq!(
            kinds("1_000 0.45 3e-4 64KB 24GB 500ms 30s 5m 2h"),
            vec![
                Int(1000),
                Float(0.45),
                Float(3e-4),
                Size(64 << 10),
                Size(24 << 30),
                Duration(500),
                Duration(30_000),
                Duration(300_000),
                Duration(7_200_000),
                Eof
            ]
        );
        assert!(err("12parsecs").contains("unknown unit `parsecs`"));
        assert!(err("1.5s").contains("needs a whole number"));
        assert!(err("99999999999999999999").contains("out of range"));
    }

    #[test]
    fn operators() {
        use TokenKind::*;
        assert_eq!(
            kinds("== != <= >= < > && || ! ... . | ? @ : -"),
            vec![
                EqEq, NotEq, LtEq, GtEq, Lt, Gt, AndAnd, OrOr, Bang, Ellipsis, Dot, Pipe, Question, At,
                Colon, Minus, Eof
            ]
        );
    }

    #[test]
    fn strings_and_comments() {
        use TokenKind::*;
        assert_eq!(
            kinds("\"a\\\"b\\n\" // line\n/* block\n */ x"),
            vec![String("a\"b\n".into()), Ident("x".into()), Eof]
        );
        assert!(err("\"open").contains("unterminated string"));
        assert!(err("\"\\q\"").contains("unknown escape"));
        assert!(err("/* open").contains("unterminated block comment"));
        assert!(err("#").contains("unexpected character `#`"));
    }

    #[test]
    fn templates_and_interpolations() {
        use TokenKind::*;
        assert_eq!(
            kinds("sql`SELECT ${a.b} -- #x ${ {k: \"}\"} } $5`"),
            vec![
                Keyword(super::Keyword::Sql),
                TemplateStart,
                TemplateText("SELECT ".into()),
                InterpStart,
                Ident("a".into()),
                Dot,
                Ident("b".into()),
                InterpEnd,
                TemplateText(" -- #x ".into()),
                InterpStart,
                LBrace,
                Ident("k".into()),
                Colon,
                String("}".into()),
                RBrace,
                InterpEnd,
                TemplateText(" $5".into()),
                TemplateEnd,
                Eof
            ]
        );
        assert!(err("sql`open").contains("unterminated template"));
        assert!(err("sql`${a").contains("unterminated `${` interpolation"));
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
