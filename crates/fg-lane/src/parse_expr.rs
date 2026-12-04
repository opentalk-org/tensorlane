//! Expression and table-block parsing for `.lane` v1.

use crate::ast::{
    Arg, BinOp, ColDef, Expr, FromSource, Lit, Pattern, SchemaField, Span, SqlPart, TableBlock, Tier,
};
use crate::lexer::{RawSqlPart, TokenKind};
use crate::parser::{ParseError, Parser, parse_expr_at};

impl Parser {
    pub(crate) fn parse_target_expr(&mut self) -> Result<Expr, ParseError> {
        let (name, span) = self.expect_name()?;
        let mut expr = Expr::Ident(name, span);
        while self.eat(&TokenKind::Dot) {
            let (field, fspan) = if self.eat(&TokenKind::Star) {
                ("*".to_string(), self.tokens[self.pos - 1].span)
            } else {
                self.expect_name()?
            };
            let merged = expr.span().merge(fspan);
            expr = Expr::Field { base: Box::new(expr), field, span: merged };
        }
        Ok(expr)
    }

    pub(crate) fn parse_paren_args(&mut self) -> Result<(Vec<Arg>, Span), ParseError> {
        self.expect(&TokenKind::LParen)?;
        let mut args = Vec::new();
        while !self.at(&TokenKind::RParen) {
            args.push(self.parse_arg()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        let end = self.expect(&TokenKind::RParen)?.span;
        Ok((args, end))
    }

    pub(crate) fn parse_arg(&mut self) -> Result<Arg, ParseError> {
        let is_kw =
            self.peek().kind.as_name().is_some() && self.peek_at(1).is_some_and(|t| t.kind == TokenKind::Eq);
        if is_kw {
            let (name, start) = self.expect_name()?;
            self.expect(&TokenKind::Eq)?;
            let value = self.parse_expr()?;
            let span = start.merge(value.span());
            Ok(Arg { name: Some(name), value, span })
        } else {
            let value = self.parse_expr()?;
            let span = value.span();
            Ok(Arg { name: None, value, span })
        }
    }

    pub(crate) fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        self.parse_add()
    }

    fn parse_add(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.parse_mul()?;
        loop {
            let op = match self.peek().kind {
                TokenKind::Plus => BinOp::Add,
                TokenKind::Minus => BinOp::Sub,
                _ => break,
            };
            self.bump();
            let rhs = self.parse_mul()?;
            let span = lhs.span().merge(rhs.span());
            lhs = Expr::BinOp { op, lhs: Box::new(lhs), rhs: Box::new(rhs), span };
        }
        Ok(lhs)
    }

    fn parse_mul(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.parse_unary()?;
        loop {
            let op = match self.peek().kind {
                TokenKind::Star => BinOp::Mul,
                TokenKind::Slash => BinOp::Div,
                _ => break,
            };
            self.bump();
            let rhs = self.parse_unary()?;
            let span = lhs.span().merge(rhs.span());
            lhs = Expr::BinOp { op, lhs: Box::new(lhs), rhs: Box::new(rhs), span };
        }
        Ok(lhs)
    }

    fn parse_unary(&mut self) -> Result<Expr, ParseError> {
        if self.at(&TokenKind::Minus) {
            let start = self.bump().span;
            let rhs = self.parse_unary()?;
            let span = start.merge(rhs.span());
            return Ok(match rhs {
                Expr::Lit(Lit::Int(v), _) => Expr::Lit(Lit::Int(-v), span),
                Expr::Lit(Lit::Float(v), _) => Expr::Lit(Lit::Float(-v), span),
                other => Expr::BinOp {
                    op: BinOp::Sub,
                    lhs: Box::new(Expr::Lit(Lit::Int(0), start)),
                    rhs: Box::new(other),
                    span,
                },
            });
        }
        self.parse_postfix()
    }

    fn parse_postfix(&mut self) -> Result<Expr, ParseError> {
        let mut expr = self.parse_primary()?;
        loop {
            if self.eat(&TokenKind::Dot) {
                let (field, fspan) = if self.eat(&TokenKind::Star) {
                    ("*".to_string(), self.tokens[self.pos - 1].span)
                } else {
                    self.expect_name()?
                };
                let span = expr.span().merge(fspan);
                expr = Expr::Field { base: Box::new(expr), field, span };
            } else if self.eat(&TokenKind::LBracket) {
                let index = self.parse_expr()?;
                let end = self.expect(&TokenKind::RBracket)?.span;
                let span = expr.span().merge(end);
                expr = Expr::Index { base: Box::new(expr), index: Box::new(index), span };
            } else if self.eat(&TokenKind::At) {
                let (tag, tspan) = self.expect_string()?;
                let span = expr.span().merge(tspan);
                expr = Expr::VersionAt { base: Box::new(expr), tag, span };
            } else if self.at(&TokenKind::LParen)
                && self.pos > 0
                && self.tokens[self.pos - 1].span.line == self.peek().span.line
            {
                let (args, end) = self.parse_paren_args()?;
                let span = expr.span().merge(end);
                expr = Expr::Call { callee: Box::new(expr), args, span };
            } else {
                break;
            }
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Expr, ParseError> {
        let tok = self.peek().clone();
        match tok.kind {
            TokenKind::Stream => {
                self.bump();
                self.expect(&TokenKind::LParen)?;
                let target = self.parse_expr()?;
                let mut args = Vec::new();
                while self.eat(&TokenKind::Comma) {
                    if self.at(&TokenKind::RParen) {
                        break;
                    }
                    args.push(self.parse_arg()?);
                }
                let end = self.expect(&TokenKind::RParen)?.span;
                Ok(Expr::Stream { target: Box::new(target), args, span: tok.span.merge(end) })
            }
            TokenKind::Actor => {
                self.bump();
                let callee = self.parse_target_expr()?;
                let (args, end) = self.parse_paren_args()?;
                Ok(Expr::Actor { callee: Box::new(callee), args, span: tok.span.merge(end) })
            }
            TokenKind::Loop => {
                self.bump();
                let (body, ret, end) = self.parse_block_body()?;
                Ok(Expr::Loop { body, ret: ret.map(Box::new), span: tok.span.merge(end) })
            }
            TokenKind::Sql => self.parse_sql(),
            TokenKind::LBrace => self.parse_brace_expr(),
            TokenKind::LBracket => self.parse_list(tok.span),
            TokenKind::LParen => self.parse_paren_or_tuple(tok.span),
            TokenKind::Str(s) => {
                self.bump();
                Ok(Expr::Lit(Lit::Str(s), tok.span))
            }
            TokenKind::Int(v) => {
                self.bump();
                Ok(Expr::Lit(Lit::Int(v), tok.span))
            }
            TokenKind::Float(v) => {
                self.bump();
                Ok(Expr::Lit(Lit::Float(v), tok.span))
            }
            TokenKind::True => {
                self.bump();
                Ok(Expr::Lit(Lit::Bool(true), tok.span))
            }
            TokenKind::False => {
                self.bump();
                Ok(Expr::Lit(Lit::Bool(false), tok.span))
            }
            TokenKind::None => {
                self.bump();
                Ok(Expr::Lit(Lit::None, tok.span))
            }
            TokenKind::DurationMs(v) => {
                self.bump();
                Ok(Expr::Lit(Lit::DurationMs(v), tok.span))
            }
            TokenKind::SizeBytes(v) => {
                self.bump();
                Ok(Expr::Lit(Lit::SizeBytes(v), tok.span))
            }
            TokenKind::Ident(name) => {
                self.bump();
                Ok(Expr::Ident(name, tok.span))
            }
            _ => Err(ParseError::at(tok.span, format!("expected expression, found {:?}", tok.kind))),
        }
    }

    fn parse_list(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.bump();
        let mut items = Vec::new();
        while !self.at(&TokenKind::RBracket) {
            items.push(self.parse_expr()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        let end = self.expect(&TokenKind::RBracket)?.span;
        Ok(Expr::List(items, start.merge(end)))
    }

    fn parse_paren_or_tuple(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.bump();
        if self.at(&TokenKind::RParen) {
            let end = self.bump().span;
            return Ok(Expr::Tuple(Vec::new(), start.merge(end)));
        }
        let first = self.parse_expr()?;
        if self.eat(&TokenKind::Comma) {
            let mut items = vec![first];
            while !self.at(&TokenKind::RParen) {
                items.push(self.parse_expr()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            let end = self.expect(&TokenKind::RParen)?.span;
            Ok(Expr::Tuple(items, start.merge(end)))
        } else {
            self.expect(&TokenKind::RParen)?;
            Ok(first)
        }
    }

    fn parse_sql(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect(&TokenKind::Sql)?.span;
        let params = if self.at(&TokenKind::LParen) { self.parse_paren_args()?.0 } else { Vec::new() };
        let tok = self.peek().clone();
        let raw_parts = match tok.kind {
            TokenKind::SqlTemplate(parts) => {
                self.bump();
                parts
            }
            _ => {
                return Err(ParseError::at(
                    tok.span,
                    format!("expected SQL template `...` after 'sql', found {:?}", tok.kind),
                ));
            }
        };
        let mut parts = Vec::with_capacity(raw_parts.len());
        for part in raw_parts {
            match part {
                RawSqlPart::Text(s) => parts.push(SqlPart::Text(s)),
                RawSqlPart::Interp(src, origin) => parts.push(SqlPart::Interp(parse_expr_at(&src, origin)?)),
            }
        }
        Ok(Expr::Sql { params, parts, span: start.merge(tok.span) })
    }

    fn parse_brace_expr(&mut self) -> Result<Expr, ParseError> {
        let start = self.expect(&TokenKind::LBrace)?.span;
        if self.at(&TokenKind::RBrace) {
            let end = self.bump().span;
            return Ok(Expr::Record(Vec::new(), start.merge(end)));
        }
        let is_eq_entry =
            self.peek().kind.as_name().is_some() && self.peek_at(1).is_some_and(|t| t.kind == TokenKind::Eq);
        if is_eq_entry {
            let (first_k, k_span) = self.expect_name()?;
            self.expect(&TokenKind::Eq)?;
            let first_v = self.parse_expr()?;
            if self.at(&TokenKind::Comma) || self.at(&TokenKind::RBrace) {
                let mut entries = vec![(first_k, first_v)];
                while self.eat(&TokenKind::Comma) {
                    if self.at(&TokenKind::RBrace) {
                        break;
                    }
                    let (k, _) = self.expect_name()?;
                    self.expect(&TokenKind::Eq)?;
                    entries.push((k, self.parse_expr()?));
                }
                let end = self.expect(&TokenKind::RBrace)?.span;
                return Ok(Expr::Record(entries, start.merge(end)));
            }
            let first_col = ColDef {
                span: k_span.merge(first_v.span()),
                pat: Pattern::Ident(first_k, k_span),
                tier: Tier::Ephemeral,
                value: first_v,
            };
            return self.finish_table_block(start, vec![first_col]);
        }
        self.finish_table_block(start, Vec::new())
    }

    fn finish_table_block(&mut self, start: Span, mut columns: Vec<ColDef>) -> Result<Expr, ParseError> {
        let (mut sources, mut fields) = (Vec::new(), Vec::new());
        while !self.at(&TokenKind::RBrace) {
            while self.eat(&TokenKind::Semi) {}
            if self.at(&TokenKind::RBrace) {
                break;
            }
            if self.at(&TokenKind::From) {
                sources.push(self.parse_from_source()?);
                continue;
            }
            let pat = self.parse_pattern()?;
            if let Pattern::Typed { name, ty, span } = pat {
                if matches!(
                    self.peek().kind,
                    TokenKind::Eq | TokenKind::TildeEq | TokenKind::DollarEq | TokenKind::StarEq
                ) {
                    let tier = self.parse_tier()?;
                    let value = self.parse_expr()?;
                    let cspan = span.merge(value.span());
                    columns.push(ColDef { pat: Pattern::Typed { name, ty, span }, tier, value, span: cspan });
                } else {
                    fields.push(SchemaField { name, ty, span });
                }
            } else {
                let tier = self.parse_tier()?;
                let value = self.parse_expr()?;
                let cspan = pat.span().merge(value.span());
                columns.push(ColDef { pat, tier, value, span: cspan });
            }
        }
        let end = self.expect(&TokenKind::RBrace)?.span;
        Ok(Expr::TableBlock(TableBlock { sources, fields, columns }, start.merge(end)))
    }

    fn parse_from_source(&mut self) -> Result<FromSource, ParseError> {
        let start = self.expect(&TokenKind::From)?.span;
        let is_key_opt = self.at(&TokenKind::LBracket)
            && self.peek_at(1).is_some_and(|t| t.kind.as_name() == Some("key"))
            && self.peek_at(2).is_some_and(|t| t.kind == TokenKind::Eq);
        let key = if is_key_opt {
            self.bump();
            self.bump();
            self.bump();
            let k = self.parse_expr()?;
            self.expect(&TokenKind::RBracket)?;
            Some(k)
        } else {
            None
        };
        let expr = self.parse_expr()?;
        let span = start.merge(expr.span());
        Ok(FromSource { key, expr, span })
    }
}
