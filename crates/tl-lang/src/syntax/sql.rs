//! Reflow SQL by moving whitespace between original tokens only. Neither AST
//! printing nor splitting on commas preserves literals, comments and templates.
use super::Result;
use sqlparser::{
    dialect::GenericDialect,
    tokenizer::{Token, Tokenizer, Whitespace},
};

struct Piece<'a> {
    text: &'a str,
    word: String,
    space: bool,
    comment: bool,
    line_comment: bool,
    run: usize,
}

fn pieces(src: &str) -> Result<Vec<Piece<'_>>> {
    let tokens = Tokenizer::new(&GenericDialect, src)
        .tokenize_with_location()
        .map_err(|e| super::invalid(format!("SQL: {e}")))?;
    let mut pieces = Vec::new();
    let (mut line, mut col, mut offset) = (1, 1, 0);
    let mut space = false;
    let mut template = None;
    for item in tokens {
        let start = offset;
        let end = item.span.end;
        for c in src[offset..].chars() {
            if (line, col) >= (end.line, end.column) {
                break;
            }
            offset += c.len_utf8();
            if c == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
        }
        // A placeholder is atomic even when a binding is an SQL keyword.
        if matches!(&item.token, Token::Placeholder(v) if v=="$") {
            template = Some(start);
            continue;
        }
        let text = if let Some(begin) = template {
            if item.token != Token::RBrace {
                continue;
            }
            template = None;
            &src[begin..offset]
        } else {
            &src[start..offset]
        };
        if matches!(item.token, Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline))
        {
            space = true;
            continue;
        }
        let comment = matches!(item.token, Token::Whitespace(_));
        let line_comment = matches!(item.token, Token::Whitespace(Whitespace::SingleLineComment { .. }));
        let word = match item.token {
            Token::Word(w) if w.quote_style.is_none() => w.value.to_ascii_uppercase(),
            Token::Comma
            | Token::LParen
            | Token::RParen
            | Token::LBracket
            | Token::RBracket
            | Token::LBrace
            | Token::RBrace
            | Token::Period => text.into(),
            _ => String::new(),
        };
        pieces.push(Piece {
            text: text.trim_end_matches(['\n', '\r']),
            word,
            space,
            comment,
            line_comment,
            run: 0,
        });
        space = false;
    }
    // Keep dotted names and their trailing punctuation on the same line.
    let mut run = 0;
    for piece in pieces.iter_mut().rev() {
        run += piece.text.chars().count();
        piece.run = run;
        if piece.space {
            run = 0;
        }
    }
    Ok(pieces)
}

#[derive(Default)]
struct Frame {
    level: usize,
    select: bool,
    projection: bool,
    on: bool,
    cases: usize,
    between: bool,
}

struct Lines {
    lines: Vec<String>,
    width: usize,
    split: bool,
}

impl Lines {
    fn push(&mut self, p: &Piece<'_>, level: usize, newline: bool) {
        let n = p.text.chars().count();
        let wrap = p.space && self.width + 1 + p.run > 110;
        if self.lines.is_empty() || self.split || newline || wrap {
            let indent = level + usize::from(wrap && !self.split && !newline);
            self.lines.push("  ".repeat(indent));
            self.width = 2 * indent;
        } else if p.space {
            self.lines.last_mut().unwrap().push(' ');
            self.width += 1;
        }
        self.lines.last_mut().unwrap().push_str(p.text);
        self.width += n;
        self.split = p.line_comment;
    }
}

pub(super) fn format(token: &str, depth: usize, col: usize) -> Result<String> {
    let src = &token[1..token.len() - 1];
    crate::query::dependencies(src)?;
    // Backtick escapes belong to the outer template lexer.
    if src.contains("\\`") {
        return Ok(token.into());
    }
    let tokens = pieces(src)?;
    if !src.contains('\n')
        && col + token.chars().count() <= 110
        && !tokens.iter().any(|t| matches!(t.word.as_str(), "JOIN" | "CASE"))
    {
        return Ok(token.into());
    }
    let mut out = Lines { lines: vec![], width: 0, split: false };
    let mut current = Frame { level: depth + 1, ..Frame::default() };
    let mut parents = vec![];
    let mut previous = "";
    let mut projection_break = false;
    for (i, p) in tokens.iter().enumerate() {
        let word = p.word.as_str();
        let next = tokens.get(i + 1).map(|p| p.word.as_str()).unwrap_or_default();
        let mut newline = projection_break;
        let mut extra = 0;
        projection_break = false;
        if matches!(word, ")" | "]" | "}")
            && let Some(parent) = parents.pop()
        {
            newline |= current.select;
            current = parent;
        }
        if previous != "." && next != "." {
            match word {
                "SELECT" => {
                    newline = true;
                    current.select = true;
                    current.projection = true;
                    projection_break = !matches!(next, "DISTINCT" | "ALL");
                }
                "DISTINCT" | "ALL" if previous == "SELECT" => {
                    newline = false;
                    projection_break = true;
                }
                "FROM" | "WHERE" | "GROUP" | "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "WINDOW"
                    if current.select && current.cases == 0 =>
                {
                    newline = true;
                    current.projection = false;
                    current.on = false;
                }
                "LEFT" | "RIGHT" | "INNER" | "FULL" | "CROSS" if matches!(next, "JOIN" | "OUTER") => {
                    newline = true;
                    current.on = false;
                }
                "JOIN" if !matches!(previous, "LEFT" | "RIGHT" | "OUTER" | "INNER" | "FULL" | "CROSS") => {
                    newline = true;
                    current.on = false;
                }
                "ON" if current.select && !current.projection => {
                    current.on = true;
                    newline = true;
                }
                "BETWEEN" => current.between = true,
                "AND" if current.between => current.between = false,
                "AND" | "OR" if current.on && current.cases == 0 => {
                    newline = true;
                    extra = 1;
                }
                "WHEN" | "ELSE" if current.cases > 0 => newline = true,
                "THEN"
                    if current.cases > 0
                        && tokens.get(i + 1).is_some_and(|t| out.width + 6 + t.run > 110) =>
                {
                    newline = true;
                    extra = 1;
                }
                "END" if current.cases > 0 => {
                    current.cases -= 1;
                    newline = true;
                }
                "," if current.projection && current.cases == 0 => projection_break = true,
                _ => {}
            }
        }
        let level = current.level
            + usize::from(
                current.projection
                    && word != "SELECT"
                    && !(previous == "SELECT" && matches!(word, "DISTINCT" | "ALL")),
            )
            + usize::from(current.on)
            + current.cases
            + extra;
        out.push(p, level, newline);
        if p.comment {
            continue;
        }
        if word == "CASE" && previous != "." && next != "." {
            current.cases += 1;
        }
        if matches!(word, "(" | "[" | "{") {
            parents.push(current);
            current = Frame { level: level + 1, ..Frame::default() };
        }
        previous = word;
    }
    Ok(format!("`\n{}\n{}`", out.lines.join("\n"), "  ".repeat(depth)))
}
