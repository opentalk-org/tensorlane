//! Recursive-descent parser for `.lane` v1 items, patterns, and types.

use crate::ast::{Expr, File, Item, Pattern, PyImportItem, Span, Tier, TypeExpr};
use crate::lexer::{LexError, Token, TokenKind, lex, lex_with_offset};
use thiserror::Error;

/// Parse error with 1-based source location.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseError {
    #[error(transparent)]
    Lex(#[from] LexError),
    #[error("parse error at {line}:{col}: {msg}")]
    Syntax { line: usize, col: usize, span: Span, msg: String },
}

impl ParseError {
    pub(crate) fn at(span: Span, msg: impl Into<String>) -> Self {
        Self::Syntax { line: span.line, col: span.col, span, msg: msg.into() }
    }
}

/// Parse a complete `.lane` file.
pub fn parse(src: &str) -> Result<File, ParseError> {
    let tokens = lex(src)?;
    let mut parser = Parser { tokens, pos: 0 };
    parser.parse_file()
}

/// Parse a single `.lane` expression (used for tests and SQL `${...}` interpolations).
pub fn parse_expr_at(src: &str, origin: Span) -> Result<Expr, ParseError> {
    let tokens = lex_with_offset(src, origin.line, origin.col, origin.start)?;
    let mut parser = Parser { tokens, pos: 0 };
    let expr = parser.parse_expr()?;
    if !parser.at(&TokenKind::Eof) {
        return Err(ParseError::at(
            parser.peek().span,
            format!("unexpected token {:?} in expression", parser.peek().kind),
        ));
    }
    Ok(expr)
}

pub(crate) struct Parser {
    pub(crate) tokens: Vec<Token>,
    pub(crate) pos: usize,
}

impl Parser {
    pub(crate) fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }
    pub(crate) fn peek_at(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }
    pub(crate) fn at(&self, kind: &TokenKind) -> bool {
        &self.peek().kind == kind
    }
    pub(crate) fn bump(&mut self) -> Token {
        let tok = self.tokens[self.pos].clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }
    pub(crate) fn eat(&mut self, kind: &TokenKind) -> bool {
        self.at(kind).then(|| self.bump()).is_some()
    }
    pub(crate) fn expect(&mut self, kind: &TokenKind) -> Result<Token, ParseError> {
        if self.at(kind) {
            Ok(self.bump())
        } else {
            let tok = self.peek();
            Err(ParseError::at(tok.span, format!("expected {kind:?}, found {:?}", tok.kind)))
        }
    }

    pub(crate) fn expect_ident(&mut self) -> Result<(String, Span), ParseError> {
        let tok = self.peek().clone();
        if let TokenKind::Ident(name) = tok.kind {
            self.bump();
            Ok((name, tok.span))
        } else {
            Err(ParseError::at(tok.span, format!("expected identifier, found {:?}", tok.kind)))
        }
    }

    pub(crate) fn expect_name(&mut self) -> Result<(String, Span), ParseError> {
        let tok = self.peek().clone();
        if let Some(name) = tok.kind.as_name() {
            let s = name.to_string();
            self.bump();
            Ok((s, tok.span))
        } else {
            Err(ParseError::at(tok.span, format!("expected name, found {:?}", tok.kind)))
        }
    }

    pub(crate) fn expect_string(&mut self) -> Result<(String, Span), ParseError> {
        let tok = self.peek().clone();
        if let TokenKind::Str(s) = tok.kind {
            self.bump();
            Ok((s, tok.span))
        } else {
            Err(ParseError::at(tok.span, format!("expected string literal, found {:?}", tok.kind)))
        }
    }

    fn parse_file(&mut self) -> Result<File, ParseError> {
        let mut items = Vec::new();
        while !self.at(&TokenKind::Eof) {
            while self.eat(&TokenKind::Semi) {}
            if self.at(&TokenKind::Eof) {
                break;
            }
            items.push(self.parse_item()?);
        }
        Ok(File { items })
    }

    fn parse_item(&mut self) -> Result<Item, ParseError> {
        match self.peek().kind {
            TokenKind::Project => self.parse_project(),
            TokenKind::Vars => self.parse_vars(),
            TokenKind::From => self.parse_py_import(),
            TokenKind::Import => self.parse_mod_import(),
            TokenKind::Op => self.parse_op_or_actor(true),
            TokenKind::Actor => self.parse_op_or_actor(false),
            TokenKind::Let => self.parse_let(),
            TokenKind::Fn => self.parse_fn(),
            TokenKind::Tune => self.parse_tune(),
            TokenKind::Storage => self.parse_storage(),
            TokenKind::Worker => self.parse_named_call(true),
            TokenKind::Run => self.parse_named_call(false),
            _ => {
                let tok = self.peek();
                Err(ParseError::at(tok.span, format!("unexpected top-level token {:?}", tok.kind)))
            }
        }
    }

    fn parse_project(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Project)?.span;
        self.expect(&TokenKind::LParen)?;
        let (name, _) = self.expect_string()?;
        let mut args = Vec::new();
        while self.eat(&TokenKind::Comma) {
            if self.at(&TokenKind::RParen) {
                break;
            }
            args.push(self.parse_arg()?);
        }
        let end = self.expect(&TokenKind::RParen)?.span;
        Ok(Item::Project { name, args, span: start.merge(end) })
    }

    fn parse_py_import(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::From)?.span;
        let (kw, kw_span) = self.expect_ident()?;
        if kw != "python" {
            return Err(ParseError::at(kw_span, format!("expected 'python', found '{kw}'")));
        }
        self.expect(&TokenKind::LParen)?;
        let (source, _) = self.expect_string()?;
        self.expect(&TokenKind::RParen)?;
        self.expect(&TokenKind::Import)?;
        let mut items = Vec::new();
        let end = if self.eat(&TokenKind::LParen) {
            while !self.at(&TokenKind::RParen) {
                items.push(self.parse_py_import_item()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RParen)?.span
        } else {
            loop {
                let item = self.parse_py_import_item()?;
                let last = item.span;
                items.push(item);
                if !self.eat(&TokenKind::Comma) {
                    break last;
                }
            }
        };
        Ok(Item::PyImport { source, items, span: start.merge(end) })
    }

    fn parse_py_import_item(&mut self) -> Result<PyImportItem, ParseError> {
        let (name, start) = self.expect_name()?;
        let (alias, end) = if self.eat(&TokenKind::As) {
            let (al, sp) = self.expect_name()?;
            (Some(al), sp)
        } else {
            (None, start)
        };
        Ok(PyImportItem { name, alias, span: start.merge(end) })
    }

    fn parse_path_arg(&mut self, start: Span, kw: &str) -> Result<(String, Span), ParseError> {
        if let TokenKind::Str(_) = self.peek().kind {
            return self.expect_string();
        }
        let (mut path, mut last_span) = (String::new(), start);
        while path.is_empty() || self.peek().span.start == last_span.end {
            let tok = self.peek().clone();
            let piece = match &tok.kind {
                TokenKind::Dot => Some("."),
                TokenKind::Slash => Some("/"),
                TokenKind::Minus => Some("-"),
                TokenKind::Star => Some("*"),
                _ => tok.kind.as_name(),
            };
            let Some(p) = piece.filter(|&p| !(path.is_empty() && p == "as")) else { break };
            path.push_str(p);
            last_span = tok.span;
            self.bump();
        }
        if path.is_empty() {
            return Err(ParseError::at(self.peek().span, format!("expected path after '{kw}'")));
        }
        Ok((path, last_span))
    }

    fn parse_vars(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Vars)?.span;
        let (path, end) = self.parse_path_arg(start, "vars")?;
        Ok(Item::Vars { path, span: start.merge(end) })
    }

    fn parse_mod_import(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Import)?.span;
        let (raw, last_span) = self.parse_path_arg(start, "import")?;
        let (path, glob) = raw.strip_suffix("/*").map_or((raw.clone(), false), |d| (d.into(), true));
        let (alias, end) = if self.eat(&TokenKind::As) {
            let (al, sp) = self.expect_ident()?;
            (Some(al), sp)
        } else {
            (None, last_span)
        };
        Ok(Item::ModImport { path, glob, alias, span: start.merge(end) })
    }

    fn parse_op_or_actor(&mut self, is_op: bool) -> Result<Item, ParseError> {
        let start = self.bump().span;
        let (name, _) = self.expect_ident()?;
        self.expect(&TokenKind::Eq)?;
        let value = self.parse_expr()?;
        let span = start.merge(value.span());
        Ok(if is_op { Item::OpDecl { name, value, span } } else { Item::ActorDecl { name, value, span } })
    }

    fn parse_let(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Let)?.span;
        let (pat, tier, mut value) = (self.parse_pattern()?, self.parse_tier()?, self.parse_expr()?);
        if let Expr::TableBlock(ref mut tb, ref mut tspan) = value
            && self.eat(&TokenKind::Eq)
        {
            let rows_expr = self.parse_expr()?;
            let rspan = rows_expr.span();
            let Expr::List(rows, _) = rows_expr else {
                return Err(ParseError::at(rspan, "expected `[ ... ]` inline row list after `=`"));
            };
            tb.inline_rows = rows;
            *tspan = tspan.merge(rspan);
        }
        let span = start.merge(value.span());
        Ok(Item::Let { pat, tier, value, span })
    }

    fn parse_fn(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Fn)?.span;
        let (name, _) = self.expect_ident()?;
        self.expect(&TokenKind::LParen)?;
        let mut params = Vec::new();
        while !self.at(&TokenKind::RParen) {
            params.push(self.expect_ident()?.0);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen)?;
        let (body, ret, end) = self.parse_block_body()?;
        Ok(Item::Fn { name, params, body, ret, span: start.merge(end) })
    }

    pub(crate) fn parse_block_body(&mut self) -> Result<(Vec<Item>, Option<Expr>, Span), ParseError> {
        self.expect(&TokenKind::LBrace)?;
        let mut body = Vec::new();
        let mut ret = None;
        while !self.at(&TokenKind::RBrace) {
            while self.eat(&TokenKind::Semi) {}
            if self.at(&TokenKind::RBrace) {
                break;
            }
            if self.eat(&TokenKind::Return) {
                ret = Some(self.parse_expr()?);
                let _ = self.eat(&TokenKind::Semi);
                break;
            }
            body.push(self.parse_item()?);
        }
        let end = self.expect(&TokenKind::RBrace)?.span;
        Ok((body, ret, end))
    }

    fn parse_tune(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Tune)?.span;
        let mut targets = Vec::new();
        if self.eat(&TokenKind::LBracket) {
            while !self.at(&TokenKind::RBracket) {
                targets.push(self.parse_target_expr()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RBracket)?;
        } else {
            targets.push(self.parse_target_expr()?);
        }
        let (args, end) = self.parse_paren_args()?;
        Ok(Item::Tune { targets, args, span: start.merge(end) })
    }

    fn parse_storage(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Storage)?.span;
        let target = self.parse_target_expr()?;
        let (args, end) = self.parse_paren_args()?;
        Ok(Item::Storage { target, args, span: start.merge(end) })
    }

    fn parse_named_call(&mut self, is_worker: bool) -> Result<Item, ParseError> {
        let start = self.bump().span;
        let (name, _) = self.expect_ident()?;
        let (args, end) = self.parse_paren_args()?;
        let span = start.merge(end);
        Ok(if is_worker { Item::Worker { name, args, span } } else { Item::Run { name, args, span } })
    }

    pub(crate) fn parse_pattern(&mut self) -> Result<Pattern, ParseError> {
        if self.at(&TokenKind::LParen) {
            let start = self.bump().span;
            let mut pats = Vec::new();
            while !self.at(&TokenKind::RParen) {
                pats.push(self.parse_pattern()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            let end = self.expect(&TokenKind::RParen)?.span;
            return Ok(Pattern::Tuple(pats, start.merge(end)));
        }
        let (name, span) = self.expect_name()?;
        if self.eat(&TokenKind::Colon) {
            let (ty, ty_end) = self.parse_type_expr()?;
            Ok(Pattern::Typed { name, ty, span: span.merge(ty_end) })
        } else {
            Ok(Pattern::Ident(name, span))
        }
    }

    fn parse_type_expr(&mut self) -> Result<(TypeExpr, Span), ParseError> {
        let (name, mut end) = self.expect_ident()?;
        let mut ty = if name == "list" && self.eat(&TokenKind::LBracket) {
            let (inner, _) = self.parse_type_expr()?;
            end = self.expect(&TokenKind::RBracket)?.span;
            TypeExpr::List(Box::new(inner))
        } else {
            TypeExpr::Named(name)
        };
        if self.eat(&TokenKind::Question) {
            end = self.tokens[self.pos - 1].span;
            ty = TypeExpr::Optional(Box::new(ty));
        }
        Ok((ty, end))
    }

    pub(crate) fn parse_tier(&mut self) -> Result<Tier, ParseError> {
        let tok = self.peek().clone();
        let tier = match tok.kind {
            TokenKind::Eq => Tier::Ephemeral,
            TokenKind::TildeEq => Tier::Cached,
            TokenKind::DollarEq => Tier::Stored,
            TokenKind::StarEq => Tier::DiskCached,
            _ => {
                return Err(ParseError::at(
                    tok.span,
                    format!("expected assignment sigil, found {:?}", tok.kind),
                ));
            }
        };
        self.bump();
        Ok(tier)
    }
}

#[cfg(test)]
#[path = "tests/parser.rs"]
mod tests;
