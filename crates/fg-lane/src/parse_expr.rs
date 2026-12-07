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
            Ok(Arg { name: Some(name), span: start.merge(value.span()), value })
        } else {
            let value = self.parse_expr()?;
            Ok(Arg { name: None, span: value.span(), value })
        }
    }

    pub(crate) fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        self.parse_add()
    }
    fn parse_add(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.parse_mul()?;
        while let Some(op) = match self.peek().kind {
            TokenKind::Plus => Some(BinOp::Add),
            TokenKind::Minus => Some(BinOp::Sub),
            _ => None,
        } {
            self.bump();
            let rhs = self.parse_mul()?;
            let span = lhs.span().merge(rhs.span());
            lhs = Expr::BinOp { op, lhs: Box::new(lhs), rhs: Box::new(rhs), span };
        }
        Ok(lhs)
    }
    fn parse_mul(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.parse_unary()?;
        while let Some(op) = match self.peek().kind {
            TokenKind::Star => Some(BinOp::Mul),
            TokenKind::Slash => Some(BinOp::Div),
            _ => None,
        } {
            self.bump();
            let rhs = self.parse_unary()?;
            let span = lhs.span().merge(rhs.span());
            lhs = Expr::BinOp { op, lhs: Box::new(lhs), rhs: Box::new(rhs), span };
        }
        Ok(lhs)
    }
    fn parse_unary(&mut self) -> Result<Expr, ParseError> {
        if !self.at(&TokenKind::Minus) {
            return self.parse_postfix();
        }
        let (start, rhs) = (self.bump().span, self.parse_unary()?);
        let span = start.merge(rhs.span());
        Ok(match rhs {
            Expr::Lit(Lit::Int(v), _) => Expr::Lit(Lit::Int(-v), span),
            Expr::Lit(Lit::Float(v), _) => Expr::Lit(Lit::Float(-v), span),
            other => Expr::BinOp {
                op: BinOp::Sub,
                lhs: Box::new(Expr::Lit(Lit::Int(0), start)),
                rhs: Box::new(other),
                span,
            },
        })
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
                let (index, end) = (self.parse_expr()?, self.expect(&TokenKind::RBracket)?.span);
                expr = Expr::Index {
                    span: expr.span().merge(end),
                    base: Box::new(expr),
                    index: Box::new(index),
                };
            } else if self.eat(&TokenKind::At) {
                let (tag, tspan) = self.expect_string()?;
                expr = Expr::VersionAt { span: expr.span().merge(tspan), base: Box::new(expr), tag };
            } else if self.at(&TokenKind::LParen)
                && self.pos > 0
                && self.tokens[self.pos - 1].span.line == self.peek().span.line
            {
                let (args, end) = self.parse_paren_args()?;
                expr = Expr::Call { span: expr.span().merge(end), callee: Box::new(expr), args };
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
            TokenKind::Str(s) => self.lit(Lit::Str(s), tok.span),
            TokenKind::Int(v) => self.lit(Lit::Int(v), tok.span),
            TokenKind::Float(v) => self.lit(Lit::Float(v), tok.span),
            TokenKind::True => self.lit(Lit::Bool(true), tok.span),
            TokenKind::False => self.lit(Lit::Bool(false), tok.span),
            TokenKind::None => self.lit(Lit::None, tok.span),
            TokenKind::DurationMs(v) => self.lit(Lit::DurationMs(v), tok.span),
            TokenKind::SizeBytes(v) => self.lit(Lit::SizeBytes(v), tok.span),
            TokenKind::Ident(name) => {
                self.bump();
                Ok(Expr::Ident(name, tok.span))
            }
            _ => Err(ParseError::at(tok.span, format!("expected expression, found {:?}", tok.kind))),
        }
    }

    fn lit(&mut self, l: Lit, span: Span) -> Result<Expr, ParseError> {
        self.bump();
        Ok(Expr::Lit(l, span))
    }
    fn parse_list(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.bump();
        let mut items = Vec::new();
        while !self.at(&TokenKind::RBracket) {
            if self.at(&TokenKind::DotDotDot) {
                let s = self.bump().span;
                let inner = self.parse_expr()?;
                let sp = s.merge(inner.span());
                items.push(Expr::Spread(Box::new(inner), sp));
            } else {
                items.push(self.parse_expr()?);
            }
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
        let TokenKind::SqlTemplate(raw_parts) = tok.kind else {
            return Err(ParseError::at(
                tok.span,
                format!("expected SQL template `...` after 'sql', found {:?}", tok.kind),
            ));
        };
        self.bump();
        let parts = raw_parts
            .into_iter()
            .map(|p| match p {
                RawSqlPart::Text(s) => Ok(SqlPart::Text(s)),
                RawSqlPart::Interp(src, origin) => Ok(SqlPart::Interp(parse_expr_at(&src, origin)?)),
            })
            .collect::<Result<Vec<_>, ParseError>>()?;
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
                return self.finish_record(start, TokenKind::Eq, (first_k, first_v));
            }
            let first_col = ColDef {
                span: k_span.merge(first_v.span()),
                pat: Pattern::Ident(first_k, k_span),
                tier: Tier::Ephemeral,
                value: first_v,
            };
            return self.finish_table_block(start, vec![first_col]);
        }
        if self.is_colon_record() {
            let (first_k, _) = self.expect_name()?;
            self.expect(&TokenKind::Colon)?;
            let first_v = self.parse_expr()?;
            return self.finish_record(start, TokenKind::Colon, (first_k, first_v));
        }
        self.finish_table_block(start, Vec::new())
    }

    fn is_colon_record(&self) -> bool {
        if self.peek().kind.as_name().is_none() || self.peek_at(1).map(|t| &t.kind) != Some(&TokenKind::Colon)
        {
            return false;
        }
        use TokenKind as K;
        match self.peek_at(2).map(|t| &t.kind) {
            Some(
                K::Str(_)
                | K::Int(_)
                | K::Float(_)
                | K::True
                | K::False
                | K::None
                | K::Minus
                | K::LBracket
                | K::LBrace
                | K::LParen
                | K::DurationMs(_)
                | K::SizeBytes(_),
            ) => true,
            Some(K::Ident(s)) if !is_schema_type(s) => {
                s.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
                    || matches!(
                        self.peek_at(3).map(|t| &t.kind),
                        Some(K::Dot | K::LParen | K::Plus | K::Minus)
                    )
            }
            _ => false,
        }
    }

    fn finish_record(
        &mut self,
        start: Span,
        sep: TokenKind,
        first: (String, Expr),
    ) -> Result<Expr, ParseError> {
        let mut entries = vec![first];
        while self.eat(&TokenKind::Comma) {
            if self.at(&TokenKind::RBrace) {
                break;
            }
            let (k, _) = self.expect_name()?;
            self.expect(&sep)?;
            entries.push((k, self.parse_expr()?));
        }
        let end = self.expect(&TokenKind::RBrace)?.span;
        Ok(Expr::Record(entries, start.merge(end)))
    }
    pub(crate) fn finish_table_block(
        &mut self,
        start: Span,
        mut columns: Vec<ColDef>,
    ) -> Result<Expr, ParseError> {
        let (mut sources, mut fields) = (Vec::new(), Vec::new());
        while !self.at(&TokenKind::RBrace) {
            while self.eat(&TokenKind::Semi) {}
            if self.at(&TokenKind::RBrace) {
                break;
            }
            if self.at(&TokenKind::From) {
                let src = self.parse_from_source()?;
                let _ = self.eat(&TokenKind::Comma);
                if let Expr::List(items, _) = &src.expr
                    && items.iter().any(|e| matches!(e, Expr::Spread(..)))
                {
                    for item in items {
                        let (expr, sp) = match item {
                            Expr::Spread(inner, sp) => (inner.as_ref().clone(), *sp),
                            other => (other.clone(), other.span()),
                        };
                        sources.push(FromSource { key: src.key.clone(), expr, span: sp });
                    }
                } else {
                    sources.push(src);
                }
                continue;
            }
            let pat = self.parse_pattern()?;
            let has_tier = matches!(
                self.peek().kind,
                TokenKind::Eq | TokenKind::TildeEq | TokenKind::DollarEq | TokenKind::DollarTildeEq
            );
            if !has_tier && let Pattern::Typed { name, ty, span } = pat {
                fields.push(SchemaField { name, ty, span });
                let _ = self.eat(&TokenKind::Comma);
            } else {
                let (tier, value) = (self.parse_tier()?, self.parse_expr()?);
                columns.push(ColDef { span: pat.span().merge(value.span()), pat, tier, value });
            }
        }
        let end = self.expect(&TokenKind::RBrace)?.span;
        let tb = TableBlock { base_type: None, sources, fields, columns, inline_rows: Vec::new() };
        Ok(Expr::TableBlock(tb, start.merge(end)))
    }
    fn parse_from_source(&mut self) -> Result<FromSource, ParseError> {
        let start = self.expect(&TokenKind::From)?.span;
        let is_key = self.at(&TokenKind::LBracket)
            && self.peek_at(1).is_some_and(|t| t.kind.as_name() == Some("key"))
            && self.peek_at(2).is_some_and(|t| t.kind == TokenKind::Eq);
        let key = if is_key {
            for _ in 0..3 {
                self.bump();
            }
            let k = self.parse_expr()?;
            self.expect(&TokenKind::RBracket)?;
            Some(k)
        } else {
            None
        };
        let expr = self.parse_expr()?;
        Ok(FromSource { key, span: start.merge(expr.span()), expr })
    }
}

fn is_schema_type(s: &str) -> bool {
    matches!(s, "str" | "int" | "float" | "bool" | "bytes" | "blob" | "json" | "tensor" | "any" | "list")
}
