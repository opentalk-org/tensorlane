use crate::ast::{
    Arg, BinOp, Binding, Call, CallOption, Equality, Expr, External, FieldDecl, FnDecl, Grouping, Ident,
    Import, ImportItem, KeywordArg, LeafSource, ListItem, Literal, LiteralValue, Loop, Member, Module,
    OpDecl, OpKind, OptionOp, Path, Pattern, Persist, ProjectionItem, RecordSchema, Segment, Sql, SqlPart,
    Stmt, StringLit, TensorShape, Tune, TypeDecl, TypeExpr, TypeKind, Typed, UnaryOp, Version,
};
use crate::error::{Span, SyntaxError};
use crate::lexer::{Keyword, Token, TokenKind, tokenize_splice};

type Result<T> = std::result::Result<T, SyntaxError>;

/// Deepest nesting of statements, expressions and types before parsing gives up.
const MAX_DEPTH: usize = 128;

pub fn parse(tokens: Vec<Token>) -> Result<Module> {
    let mut p = Parser::new(tokens);
    let mut stmts = Vec::new();
    while !p.at(&TokenKind::Eof) {
        stmts.push(p.stmt()?);
    }
    Ok(Module { stmts })
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    prev_end: usize,
    depth: usize,
}

impl Parser {
    fn new(mut tokens: Vec<Token>) -> Self {
        if tokens.last().is_none_or(|t| t.kind != TokenKind::Eof) {
            let end = tokens.last().map_or(0, |t| t.span.1);
            tokens.push(Token { kind: TokenKind::Eof, span: Span(end, end) });
        }
        Self { tokens, pos: 0, prev_end: 0, depth: 0 }
    }

    // ---- token cursor ----

    fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn nth(&self, n: usize) -> &TokenKind {
        &self.tokens[(self.pos + n).min(self.tokens.len() - 1)].kind
    }

    fn at(&self, kind: &TokenKind) -> bool {
        self.peek().kind == *kind
    }

    fn at_word(&self, word: &str) -> bool {
        is_word(&self.peek().kind, word)
    }

    fn start(&self) -> usize {
        self.peek().span.0
    }

    fn span_from(&self, start: usize) -> Span {
        Span(start, self.prev_end.max(start))
    }

    fn next(&mut self) -> Token {
        let token = self.peek().clone();
        if token.kind != TokenKind::Eof {
            self.pos += 1;
            self.prev_end = token.span.1;
        }
        token
    }

    fn eat(&mut self, kind: &TokenKind) -> Option<Span> {
        self.at(kind).then(|| self.next().span)
    }

    fn eat_keyword(&mut self, keyword: Keyword) -> Option<Span> {
        self.eat(&TokenKind::Keyword(keyword))
    }

    fn expect(&mut self, kind: &TokenKind) -> Result<Span> {
        self.eat(kind).ok_or_else(|| self.expected(&kind.describe()))
    }

    fn expected(&self, what: &str) -> SyntaxError {
        let token = self.peek();
        SyntaxError::new(format!("expected {what}, found {}", token.kind.describe()), token.span)
    }

    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(SyntaxError::new("nested too deeply", self.peek().span));
        }
        let result = f(self);
        self.depth -= 1;
        result
    }

    /// Items separated by commas, with an optional trailing comma, up to `close`; the opener is
    /// already consumed.
    fn delimited<T>(
        &mut self,
        open: Span,
        close: TokenKind,
        mut item: impl FnMut(&mut Self) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut items = Vec::new();
        loop {
            if self.eat(&close).is_some() {
                return Ok(items);
            }
            if self.at(&TokenKind::Eof) {
                return Err(unclosed(open, &close));
            }
            items.push(item(self)?);
            if self.eat(&TokenKind::Comma).is_none() {
                return match self.eat(&close) {
                    Some(_) => Ok(items),
                    None if self.at(&TokenKind::Eof) => Err(unclosed(open, &close)),
                    None => Err(self.expected(&format!("`,` or {}", close.describe()))),
                };
            }
        }
    }

    /// Items between braces with no separator of their own.
    fn braced<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let open = self.expect(&TokenKind::LBrace)?;
        let mut items = Vec::new();
        while self.eat(&TokenKind::RBrace).is_none() {
            if self.at(&TokenKind::Eof) {
                return Err(unclosed(open, &TokenKind::RBrace));
            }
            items.push(item(self)?);
        }
        Ok(items)
    }

    fn name(&mut self, what: &str) -> Result<Ident> {
        let TokenKind::Ident(name) = &self.peek().kind else {
            return Err(self.expected(what));
        };
        let name = name.clone();
        Ok(Ident { name, span: self.next().span })
    }

    /// A name or a reserved word, as after `.`, before `=` in an argument or after `@`.
    fn ident(&mut self, what: &str) -> Result<Ident> {
        let name = match &self.peek().kind {
            TokenKind::Ident(name) => name.clone(),
            TokenKind::Keyword(keyword) => keyword.as_str().to_owned(),
            _ => return Err(self.expected(what)),
        };
        Ok(Ident { name, span: self.next().span })
    }

    fn string(&mut self, what: &str) -> Result<StringLit> {
        let TokenKind::String(value) = &self.peek().kind else {
            return Err(self.expected(what));
        };
        let value = value.clone();
        Ok(StringLit { value, span: self.next().span })
    }

    // ---- statements ----

    fn stmt(&mut self) -> Result<Stmt> {
        self.nested(Self::stmt_inner)
    }

    fn stmt_inner(&mut self) -> Result<Stmt> {
        let start = self.start();
        Ok(match self.peek().kind.clone() {
            TokenKind::Keyword(Keyword::Import) => Stmt::Import(self.import_module()?),
            TokenKind::Keyword(Keyword::From) => Stmt::Import(self.import_leaf()?),
            TokenKind::Keyword(Keyword::Type) => Stmt::Type(self.type_decl()?),
            TokenKind::Keyword(Keyword::External) => {
                self.next();
                let decl = self.typed(true)?;
                Stmt::External(External { decl, span: self.span_from(start) })
            }
            TokenKind::Keyword(Keyword::Fn) => Stmt::Fn(self.fn_decl()?),
            TokenKind::Keyword(Keyword::Tune) => Stmt::Tune(self.tune()?),
            TokenKind::Keyword(Keyword::Return) => {
                self.next();
                let value = self.expr()?;
                Stmt::Return { value, span: self.span_from(start) }
            }
            TokenKind::Keyword(Keyword::Deterministic | Keyword::Op | Keyword::Actor) => {
                Stmt::Op(self.op_decl()?)
            }
            TokenKind::Keyword(Keyword::Let | Keyword::Temp) => Stmt::Let(self.let_stmt()?),
            TokenKind::Ident(word)
                if (word == "store" || word == "disk")
                    && *self.nth(1) == TokenKind::Keyword(Keyword::Let) =>
            {
                Stmt::Let(self.let_stmt()?)
            }
            _ => return Err(self.expected("a statement")),
        })
    }

    fn import_module(&mut self) -> Result<Import> {
        let start = self.start();
        self.next();
        let path = self.string("a module path")?;
        let alias = self.alias()?;
        Ok(Import::Module { path, alias, span: self.span_from(start) })
    }

    fn import_leaf(&mut self) -> Result<Import> {
        let start = self.start();
        self.next();
        let source = if self.eat_keyword(Keyword::Pkg).is_some() {
            LeafSource::Package(self.string("a package name")?)
        } else {
            LeafSource::Path(self.string("a file path or `pkg`")?)
        };
        self.expect(&TokenKind::Keyword(Keyword::Import))?;
        let items = match self.eat(&TokenKind::LParen) {
            Some(open) => self.delimited(open, TokenKind::RParen, Self::import_item)?,
            None => {
                let mut items = vec![self.import_item()?];
                while self.eat(&TokenKind::Comma).is_some() {
                    items.push(self.import_item()?);
                }
                items
            }
        };
        Ok(Import::Leaf { source, items, span: self.span_from(start) })
    }

    fn import_item(&mut self) -> Result<ImportItem> {
        let name = self.name("an import name")?;
        let alias = self.alias()?;
        Ok(ImportItem { name, alias })
    }

    fn alias(&mut self) -> Result<Option<Ident>> {
        match self.eat_keyword(Keyword::As) {
            Some(_) => Ok(Some(self.name("a name after `as`")?)),
            None => Ok(None),
        }
    }

    fn type_decl(&mut self) -> Result<TypeDecl> {
        let start = self.start();
        self.next();
        let name = self.name("a type name")?;
        if self.eat(&TokenKind::Eq).is_none() && !self.at(&TokenKind::LBrace) {
            return Err(self.expected("`{` or `=`"));
        }
        let ty = self.type_expr()?;
        Ok(TypeDecl { name, ty, span: self.span_from(start) })
    }

    fn fn_decl(&mut self) -> Result<FnDecl> {
        let start = self.start();
        self.next();
        let name = self.name("a function name")?;
        let open = self.expect(&TokenKind::LParen)?;
        let params = self.delimited(open, TokenKind::RParen, |p| p.name("a parameter name"))?;
        let body = self.braced(Self::stmt)?;
        Ok(FnDecl { name, params, body, span: self.span_from(start) })
    }

    fn tune(&mut self) -> Result<Tune> {
        let start = self.start();
        self.next();
        let mut targets = vec![self.path()?];
        while self.eat(&TokenKind::Comma).is_some() {
            targets.push(self.path()?);
        }
        let fields = self.braced(|p| {
            let field = p.keyword_arg()?;
            p.eat(&TokenKind::Comma);
            Ok(field)
        })?;
        Ok(Tune { targets, fields, span: self.span_from(start) })
    }

    fn op_decl(&mut self) -> Result<OpDecl> {
        let start = self.start();
        let deterministic = self.eat_keyword(Keyword::Deterministic);
        let kind = if self.eat_keyword(Keyword::Op).is_some() {
            OpKind::Op
        } else if self.eat_keyword(Keyword::Actor).is_some() {
            OpKind::Actor
        } else {
            return Err(self.expected("`op` or `actor`"));
        };
        let name = self.name("a name")?;
        self.expect(&TokenKind::Eq)?;
        let constructor = self.expr()?;
        Ok(OpDecl { deterministic, kind, name, constructor, span: self.span_from(start) })
    }

    fn let_stmt(&mut self) -> Result<Binding> {
        let start = self.start();
        let persist = self.persist_prefix();
        self.expect(&TokenKind::Keyword(Keyword::Let))?;
        self.binding_rest(start, persist)
    }

    /// An `extend` column; `store` and `disk` are prefixes only before a pattern.
    fn column(&mut self) -> Result<Binding> {
        let start = self.start();
        let prefixed = match &self.peek().kind {
            TokenKind::Keyword(Keyword::Temp) => true,
            kind if is_word(kind, "store") || is_word(kind, "disk") => {
                matches!(self.nth(1), TokenKind::Ident(_) | TokenKind::LParen)
            }
            _ => false,
        };
        let persist = if prefixed { self.persist_prefix() } else { None };
        self.binding_rest(start, persist)
    }

    fn binding_rest(&mut self, start: usize, persist: Option<(Persist, Span)>) -> Result<Binding> {
        let pattern = self.pattern()?;
        self.expect(&TokenKind::Eq)?;
        let value = self.expr()?;
        Ok(Binding { persist, pattern, value, span: self.span_from(start) })
    }

    fn persist_prefix(&mut self) -> Option<(Persist, Span)> {
        let persist = match &self.peek().kind {
            TokenKind::Keyword(Keyword::Temp) => Persist::Temp,
            kind if is_word(kind, "store") => Persist::Store,
            kind if is_word(kind, "disk") => Persist::Disk,
            _ => return None,
        };
        Some((persist, self.next().span))
    }

    fn pattern(&mut self) -> Result<Pattern> {
        let Some(open) = self.eat(&TokenKind::LParen) else {
            return Ok(Pattern::Name(self.typed(false)?));
        };
        let items = self.delimited(open, TokenKind::RParen, |p| p.typed(false))?;
        let span = self.span_from(open.0);
        if items.is_empty() {
            return Err(SyntaxError::new("expected at least one name", span));
        }
        Ok(Pattern::Tuple { items, span })
    }

    fn typed(&mut self, require_type: bool) -> Result<Typed> {
        let start = self.start();
        let name = self.name("a name")?;
        let ty = if self.eat(&TokenKind::Colon).is_some() {
            Some(self.type_expr()?)
        } else if require_type {
            return Err(self.expected("`:` and a type"));
        } else {
            None
        };
        Ok(Typed { name, ty, span: self.span_from(start) })
    }

    // ---- types ----

    fn type_expr(&mut self) -> Result<TypeExpr> {
        self.nested(Self::type_union)
    }

    fn type_union(&mut self) -> Result<TypeExpr> {
        let start = self.start();
        let first = self.type_member()?;
        if !self.at(&TokenKind::Pipe) {
            return Ok(first);
        }
        let mut members = vec![first];
        while self.eat(&TokenKind::Pipe).is_some() {
            members.push(self.type_member()?);
        }
        Ok(TypeExpr { kind: TypeKind::Union(members), nullable: false, span: self.span_from(start) })
    }

    fn type_member(&mut self) -> Result<TypeExpr> {
        let start = self.start();
        let kind = self.type_atom()?;
        let nullable = self.eat(&TokenKind::Question).is_some();
        Ok(TypeExpr { kind, nullable, span: self.span_from(start) })
    }

    fn type_atom(&mut self) -> Result<TypeKind> {
        let kind = &self.peek().kind;
        if *kind == TokenKind::LBrace {
            return Ok(TypeKind::Record(self.record_schema()?));
        }
        if is_word(kind, "list") && *self.nth(1) == TokenKind::LBracket {
            self.next();
            self.next();
            let element = self.type_expr()?;
            self.expect(&TokenKind::RBracket)?;
            return Ok(TypeKind::List(Box::new(element)));
        }
        if is_word(kind, "tensor") && *self.nth(1) != TokenKind::Dot {
            self.next();
            let Some(open) = self.eat(&TokenKind::LBracket) else {
                return Ok(TypeKind::Tensor(None));
            };
            let dtype = self.name("a dtype")?;
            let mut dims = Vec::new();
            while self.eat(&TokenKind::Comma).is_some() && !self.at(&TokenKind::RBracket) {
                let TokenKind::Int(dim) = self.peek().kind else {
                    return Err(self.expected("a dimension"));
                };
                dims.push((dim, self.next().span));
            }
            self.expect(&TokenKind::RBracket)?;
            return Ok(TypeKind::Tensor(Some(TensorShape { dtype, dims, span: self.span_from(open.0) })));
        }
        if matches!(kind, TokenKind::Ident(_) | TokenKind::Star) {
            return Ok(TypeKind::Named(self.path()?));
        }
        Err(self.expected("a type"))
    }

    fn record_schema(&mut self) -> Result<RecordSchema> {
        let start = self.start();
        let fields = self.braced(|p| {
            let start = p.start();
            let key = p.eat_keyword(Keyword::Key);
            let decl = p.typed(true)?;
            let span = p.span_from(start);
            p.eat(&TokenKind::Comma);
            Ok(FieldDecl { key, decl, span })
        })?;
        Ok(RecordSchema { fields, span: self.span_from(start) })
    }

    fn path(&mut self) -> Result<Path> {
        let start = self.start();
        let mut segments = vec![self.segment(true)?];
        while self.eat(&TokenKind::Dot).is_some() {
            segments.push(self.segment(false)?);
        }
        Ok(Path { segments, span: self.span_from(start) })
    }

    fn segment(&mut self, first: bool) -> Result<Segment> {
        if let Some(span) = self.eat(&TokenKind::Star) {
            return Ok(Segment::Wildcard(span));
        }
        let name = if first { self.name("a name")? } else { self.ident("a name after `.`")? };
        Ok(Segment::Name(name))
    }

    // ---- expressions ----

    fn expr(&mut self) -> Result<Expr> {
        self.nested(|p| p.binary(1))
    }

    fn binary(&mut self, min: u8) -> Result<Expr> {
        let start = self.start();
        let mut left = self.unary()?;
        while let Some((op, prec)) = binary_op(&self.peek().kind).filter(|&(_, prec)| prec >= min) {
            self.next();
            let right = self.binary(prec + 1)?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                span: self.span_from(start),
            };
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Expr> {
        let start = self.start();
        let op = match self.peek().kind {
            TokenKind::Bang => UnaryOp::Not,
            TokenKind::Minus => UnaryOp::Neg,
            _ => return self.postfix(),
        };
        self.next();
        let expr = self.nested(Self::unary)?;
        Ok(Expr::Unary { op, expr: Box::new(expr), span: self.span_from(start) })
    }

    fn postfix(&mut self) -> Result<Expr> {
        let start = self.start();
        let mut expr = self.primary()?;
        loop {
            let kind = &self.peek().kind;
            expr = if *kind == TokenKind::At {
                self.next();
                let version = if matches!(self.peek().kind, TokenKind::String(_)) {
                    Version::Ref(self.string("a version")?)
                } else {
                    Version::Name(self.ident("a version name or string")?)
                };
                Expr::Version { base: Box::new(expr), version, span: self.span_from(start) }
            } else if is_word(kind, "pick") && *self.nth(1) == TokenKind::LBrace {
                self.next();
                let items = self.projection_items()?;
                Expr::Pick { base: Box::new(expr), items, span: self.span_from(start) }
            } else if is_word(kind, "omit") && *self.nth(1) == TokenKind::LBrace {
                self.next();
                let items = self.projection_items()?;
                Expr::Omit { base: Box::new(expr), items, span: self.span_from(start) }
            } else if *kind == TokenKind::Keyword(Keyword::Extend) {
                self.next();
                let columns = self.braced(Self::column)?;
                Expr::Extend { base: Box::new(expr), columns, span: self.span_from(start) }
            } else {
                return Ok(expr);
            };
        }
    }

    fn projection_items(&mut self) -> Result<Vec<ProjectionItem>> {
        let open = self.expect(&TokenKind::LBrace)?;
        self.delimited(open, TokenKind::RBrace, |p| {
            let start = p.start();
            let name = p.name("a column name")?;
            let optional = p.eat(&TokenKind::Question);
            let alias = p.alias()?;
            Ok(ProjectionItem { name, optional, alias, span: p.span_from(start) })
        })
    }

    fn primary(&mut self) -> Result<Expr> {
        let token = self.peek().clone();
        let value = match token.kind {
            TokenKind::Int(v) => LiteralValue::Int(v),
            TokenKind::Float(v) => LiteralValue::Float(v),
            TokenKind::Size(v) => LiteralValue::Size(v),
            TokenKind::Duration(v) => LiteralValue::Duration(v),
            TokenKind::String(s) => LiteralValue::String(s),
            TokenKind::Keyword(Keyword::True) => LiteralValue::Bool(true),
            TokenKind::Keyword(Keyword::False) => LiteralValue::Bool(false),
            TokenKind::Keyword(Keyword::None) => LiteralValue::None,
            TokenKind::Keyword(Keyword::Sql) => return self.sql(),
            TokenKind::LBracket => return self.list(),
            TokenKind::LParen => return self.paren(),
            TokenKind::LBrace => return self.record(),
            TokenKind::Keyword(Keyword::Loop) => return self.loop_expr(),
            TokenKind::Keyword(Keyword::Broadcast | Keyword::Latest | Keyword::Secret | Keyword::Stream)
                if *self.nth(1) == TokenKind::LParen =>
            {
                let name = self.ident("a name")?;
                let callee = Path { span: name.span, segments: vec![Segment::Name(name)] };
                return self.call(callee).map(Expr::Call);
            }
            TokenKind::Ident(_) | TokenKind::Star => {
                let path = self.path()?;
                if self.at(&TokenKind::LParen) && !self.paren_starts_pattern() {
                    return self.call(path).map(Expr::Call);
                }
                return Ok(Expr::Path(path));
            }
            TokenKind::Template(_) => {
                return Err(SyntaxError::new("a template needs the `sql` prefix", token.span));
            }
            _ => return Err(self.expected("an expression")),
        };
        self.next();
        Ok(Expr::Literal(Literal { value, span: token.span }))
    }

    /// Whether the `(` ahead opens a tuple pattern (`(a, b) = …`) rather than call arguments,
    /// as when an `extend` column follows one ending in a bare reference.
    fn paren_starts_pattern(&self) -> bool {
        if !matches!(self.nth(1), TokenKind::Ident(_)) {
            return false;
        }
        let mut depth = 0usize;
        for (offset, token) in self.tokens[self.pos..].iter().enumerate() {
            match token.kind {
                TokenKind::LParen | TokenKind::LBracket | TokenKind::LBrace => depth += 1,
                TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return *self.nth(offset + 1) == TokenKind::Eq;
                    }
                }
                TokenKind::Eof => return false,
                _ => {}
            }
        }
        false
    }

    fn list(&mut self) -> Result<Expr> {
        let open = self.next().span;
        let items = self.delimited(open, TokenKind::RBracket, |p| match p.eat(&TokenKind::Ellipsis) {
            Some(dots) => {
                let expr = p.expr()?;
                Ok(ListItem::Spread { expr, span: p.span_from(dots.0) })
            }
            None => p.expr().map(ListItem::Expr),
        })?;
        Ok(Expr::List { items, span: self.span_from(open.0) })
    }

    /// `(x)` groups and yields `x` itself; `(x,)` and `(x, y)` are tuples.
    fn paren(&mut self) -> Result<Expr> {
        let open = self.next().span;
        if self.at(&TokenKind::RParen) {
            return Err(SyntaxError::new(
                "empty parentheses are only allowed in calls and parameter lists",
                Span(open.0, self.peek().span.1),
            ));
        }
        let first = self.expr()?;
        if self.eat(&TokenKind::RParen).is_some() {
            return Ok(first);
        }
        if self.eat(&TokenKind::Comma).is_none() {
            if self.at(&TokenKind::Eof) {
                return Err(unclosed(open, &TokenKind::RParen));
            }
            return Err(self.expected("`,` or `)`"));
        }
        let mut items = vec![first];
        items.extend(self.delimited(open, TokenKind::RParen, Self::expr)?);
        Ok(Expr::Tuple { items, span: self.span_from(open.0) })
    }

    fn record(&mut self) -> Result<Expr> {
        let open = self.next().span;
        let members = self.delimited(open, TokenKind::RBrace, |p| {
            let name = p.name("a field name")?;
            p.expect(&TokenKind::Colon)?;
            let value = p.expr()?;
            Ok(Member { name, value })
        })?;
        Ok(Expr::Record { members, span: self.span_from(open.0) })
    }

    fn loop_expr(&mut self) -> Result<Expr> {
        let start = self.next().span.0;
        let args = match self.eat(&TokenKind::LParen) {
            Some(open) => self.arguments(open, false)?.0,
            None => Vec::new(),
        };
        let until = match self.eat_keyword(Keyword::Until) {
            Some(_) => Some(Box::new(self.expr()?)),
            None => None,
        };
        let body = self.braced(Self::stmt)?;
        Ok(Expr::Loop(Loop { args, until, body, span: self.span_from(start) }))
    }

    // ---- calls ----

    fn call(&mut self, callee: Path) -> Result<Call> {
        let start = callee.span.0;
        let open = self.expect(&TokenKind::LParen)?;
        let (args, grouping) = self.arguments(open, true)?;
        Ok(Call { callee, args, grouping, span: self.span_from(start) })
    }

    /// Arguments after `(` through `)`; a grouping clause may follow any argument, and only
    /// options may come after it.
    fn arguments(&mut self, open: Span, allow_grouping: bool) -> Result<(Vec<Arg>, Option<Grouping>)> {
        let mut args = Vec::new();
        let mut grouping = None;
        loop {
            if self.eat(&TokenKind::RParen).is_some() {
                return Ok((args, grouping));
            }
            if self.at(&TokenKind::Eof) {
                return Err(unclosed(open, &TokenKind::RParen));
            }
            if grouping.is_some() && !self.at(&TokenKind::At) {
                return Err(self.expected("an `@` option or `)` after the grouping clause"));
            }
            args.push(self.argument()?);
            if self.at_grouping() {
                let span = self.peek().span;
                if !allow_grouping {
                    return Err(SyntaxError::new("a grouping clause is only allowed in a call", span));
                }
                if grouping.is_some() {
                    return Err(SyntaxError::new("a call takes one grouping clause", span));
                }
                grouping = Some(self.grouping()?);
            }
            if self.eat(&TokenKind::Comma).is_none() {
                return match self.eat(&TokenKind::RParen) {
                    Some(_) => Ok((args, grouping)),
                    None if self.at(&TokenKind::Eof) => Err(unclosed(open, &TokenKind::RParen)),
                    None => Err(self.expected("`,` or `)`")),
                };
            }
        }
    }

    fn argument(&mut self) -> Result<Arg> {
        if self.at(&TokenKind::At) {
            return self.call_option().map(Arg::Option);
        }
        if matches!(self.peek().kind, TokenKind::Ident(_) | TokenKind::Keyword(_))
            && *self.nth(1) == TokenKind::Eq
        {
            return self.keyword_arg().map(Arg::Keyword);
        }
        self.expr().map(Arg::Positional)
    }

    fn keyword_arg(&mut self) -> Result<KeywordArg> {
        let start = self.start();
        let name = self.ident("a name")?;
        self.expect(&TokenKind::Eq)?;
        let value = self.expr()?;
        Ok(KeywordArg { name, value, span: self.span_from(start) })
    }

    fn call_option(&mut self) -> Result<CallOption> {
        let start = self.next().span.0;
        let name = self.ident("an option name")?;
        let op = if self.eat(&TokenKind::Eq).is_some() {
            OptionOp::Eq
        } else if self.eat(&TokenKind::LtEq).is_some() {
            OptionOp::LtEq
        } else {
            return Err(self.expected("`=` or `<=`"));
        };
        let value = self.expr()?;
        Ok(CallOption { name, op, value, span: self.span_from(start) })
    }

    fn at_grouping(&self) -> bool {
        (self.at_word("group") || self.at_word("cogroup"))
            && (is_word(self.nth(1), "by") || is_word(self.nth(1), "all"))
    }

    fn grouping(&mut self) -> Result<Grouping> {
        let start = self.start();
        let cogroup = self.at_word("cogroup");
        self.next();
        let by = is_word(&self.next().kind, "by");
        Ok(match (cogroup, by) {
            (false, false) => Grouping::GroupAll(self.span_from(start)),
            (true, false) => Grouping::CogroupAll(self.span_from(start)),
            (false, true) => {
                let mut columns = vec![self.path()?];
                while self.at(&TokenKind::Comma) && matches!(self.nth(1), TokenKind::Ident(_)) {
                    self.next();
                    columns.push(self.path()?);
                }
                Grouping::GroupBy { columns, span: self.span_from(start) }
            }
            (true, true) => {
                let mut equalities = vec![self.equality()?];
                while self.at_word("and") {
                    self.next();
                    equalities.push(self.equality()?);
                }
                Grouping::CogroupBy { equalities, span: self.span_from(start) }
            }
        })
    }

    fn equality(&mut self) -> Result<Equality> {
        let start = self.start();
        let mut columns = vec![self.path()?];
        self.expect(&TokenKind::EqEq)?;
        columns.push(self.path()?);
        while self.eat(&TokenKind::EqEq).is_some() {
            columns.push(self.path()?);
        }
        Ok(Equality { columns, span: self.span_from(start) })
    }

    // ---- sql ----

    fn sql(&mut self) -> Result<Expr> {
        let start = self.next().span.0;
        let TokenKind::Template(text) = &self.peek().kind else {
            return Err(self.expected("a template after `sql`"));
        };
        let text = text.clone();
        let template = self.next().span;
        let parts = sql_parts(&text, template.0 + 1)?;
        Ok(Expr::Sql(Sql { parts, span: self.span_from(start) }))
    }
}

/// Splits a template's text, which starts at byte `base` of the source, at `${…}` splices,
/// leaving those inside SQL quotes, comments and dollar-quoted strings as text.
fn sql_parts(text: &str, base: usize) -> Result<Vec<SqlPart>> {
    let bytes = text.as_bytes();
    let span = |from: usize, to: usize| Span(base + from, base + to);
    let mut parts = Vec::new();
    let (mut from, mut i) = (0, 0);
    while i < bytes.len() {
        i = match (bytes[i], bytes.get(i + 1)) {
            (b'\\', _) => i + 2,
            (quote @ (b'\'' | b'"'), _) => skip_quoted(bytes, i, quote),
            (b'-', Some(b'-')) => bytes[i..].iter().position(|&b| b == b'\n').map_or(bytes.len(), |n| i + n),
            (b'/', Some(b'*')) => skip_block_comment(bytes, i),
            (b'$', Some(b'{')) => {
                if from < i {
                    parts.push(SqlPart::Text(text[from..i].to_owned(), span(from, i)));
                }
                let (value, end) = splice(text, i, base)?;
                parts.push(SqlPart::Splice { value, span: span(i, end) });
                from = end;
                end
            }
            (b'$', _) => skip_dollar_quoted(bytes, i),
            _ => i + 1,
        };
    }
    if from < bytes.len() {
        parts.push(SqlPart::Text(text[from..].to_owned(), span(from, bytes.len())));
    }
    Ok(parts)
}

/// Parses the splice opening at byte `open` of `text` and returns its value and the end of its
/// `}`, both relative to `text`; spans in the value are shifted by `base`.
fn splice(text: &str, open: usize, base: usize) -> Result<(Expr, usize)> {
    let shift = |s: Span| Span(s.0 + base, s.1 + base);
    let mut tokens =
        tokenize_splice(text, open + 2).map_err(|e| SyntaxError::new(e.message, shift(e.span)))?;
    for token in &mut tokens {
        token.span = shift(token.span);
    }
    let close = tokens.pop().map_or(shift(Span(text.len(), text.len())), |t| t.span);
    if tokens.is_empty() {
        return Err(SyntaxError::new("empty `${}` splice", Span(base + open, close.1)));
    }
    tokens.push(Token { kind: TokenKind::Eof, span: close });
    let mut parser = Parser::new(tokens);
    let value = parser.expr()?;
    if !parser.at(&TokenKind::Eof) {
        return Err(parser.expected("`}` after the splice value"));
    }
    Ok((value, close.1 - base))
}

fn unclosed(open: Span, close: &TokenKind) -> SyntaxError {
    let opener = match close {
        TokenKind::RParen => "(",
        TokenKind::RBracket => "[",
        _ => "{",
    };
    SyntaxError::new(format!("unclosed `{opener}`"), open)
}

fn is_word(kind: &TokenKind, word: &str) -> bool {
    matches!(kind, TokenKind::Ident(name) if name == word)
}

fn binary_op(kind: &TokenKind) -> Option<(BinOp, u8)> {
    Some(match kind {
        TokenKind::OrOr => (BinOp::Or, 1),
        TokenKind::AndAnd => (BinOp::And, 2),
        TokenKind::EqEq => (BinOp::Eq, 3),
        TokenKind::NotEq => (BinOp::NotEq, 3),
        TokenKind::Lt => (BinOp::Lt, 4),
        TokenKind::LtEq => (BinOp::LtEq, 4),
        TokenKind::Gt => (BinOp::Gt, 4),
        TokenKind::GtEq => (BinOp::GtEq, 4),
        TokenKind::Plus => (BinOp::Add, 5),
        TokenKind::Minus => (BinOp::Sub, 5),
        TokenKind::Star => (BinOp::Mul, 6),
        TokenKind::Slash => (BinOp::Div, 6),
        _ => return None,
    })
}

/// The end of a SQL quoted string or identifier starting at `i`; a doubled quote escapes it.
fn skip_quoted(bytes: &[u8], i: usize, quote: u8) -> usize {
    let mut j = i + 1;
    while j < bytes.len() {
        if bytes[j] == quote {
            if bytes.get(j + 1) != Some(&quote) {
                return j + 1;
            }
            j += 1;
        }
        j += 1;
    }
    bytes.len()
}

/// The end of a SQL block comment starting at `i`; block comments nest.
fn skip_block_comment(bytes: &[u8], i: usize) -> usize {
    let (mut depth, mut j) = (0usize, i);
    while j + 1 < bytes.len() {
        match (bytes[j], bytes[j + 1]) {
            (b'/', b'*') => depth += 1,
            (b'*', b'/') => {
                depth -= 1;
                if depth == 0 {
                    return j + 2;
                }
            }
            _ => {
                j += 1;
                continue;
            }
        }
        j += 2;
    }
    bytes.len()
}

/// The end of a dollar-quoted string (`$$…$$`, `$tag$…$tag$`) starting at `i`, or just past the
/// `$` when it starts none.
fn skip_dollar_quoted(bytes: &[u8], i: usize) -> usize {
    let tag_end =
        i + 1 + bytes[i + 1..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_').count();
    if bytes.get(tag_end) != Some(&b'$') {
        return i + 1;
    }
    let tag = &bytes[i..=tag_end];
    let body = tag_end + 1;
    bytes[body..].windows(tag.len()).position(|w| w == tag).map_or(bytes.len(), |n| body + n + tag.len())
}

#[cfg(test)]
mod tests {
    use crate::ast::*;
    use crate::error::{Span, SyntaxError};
    use crate::parse;

    fn module(src: &str) -> Module {
        parse(src).unwrap_or_else(|e| panic!("{src:?}\n{}", e.format(src)))
    }

    fn err(src: &str) -> SyntaxError {
        match parse(src) {
            Ok(m) => panic!("{src:?} parsed unexpectedly: {m:?}"),
            Err(e) => e,
        }
    }

    fn msg(src: &str) -> String {
        err(src).message
    }

    fn stmts(src: &str) -> Vec<String> {
        module(src).stmts.iter().map(stmt).collect()
    }

    fn value(src: &str) -> Expr {
        match module(&format!("let x = {src}")).stmts.as_slice() {
            [Stmt::Let(b)] => b.value.clone(),
            other => panic!("{src:?} gave {other:?}"),
        }
    }

    fn ex(src: &str) -> String {
        expr(&value(src))
    }

    // ---- a compact printer, so tests compare structure without spans ----

    fn join<T>(items: &[T], f: impl Fn(&T) -> String, sep: &str) -> String {
        items.iter().map(f).collect::<Vec<_>>().join(sep)
    }

    fn alias(a: &Option<Ident>) -> String {
        a.as_ref().map_or(String::new(), |a| format!(" as {}", a.name))
    }

    fn path(p: &Path) -> String {
        join(
            &p.segments,
            |s| match s {
                Segment::Name(i) => i.name.clone(),
                Segment::Wildcard(_) => "*".into(),
            },
            ".",
        )
    }

    fn ty(t: &TypeExpr) -> String {
        let base = match &t.kind {
            TypeKind::Named(p) => path(p),
            TypeKind::List(e) => format!("list[{}]", ty(e)),
            TypeKind::Tensor(None) => "tensor".into(),
            TypeKind::Tensor(Some(s)) => {
                format!("tensor[{}{}]", s.dtype.name, join(&s.dims, |(d, _)| format!(", {d}"), ""))
            }
            TypeKind::Record(r) => format!("{{{}}}", join(&r.fields, field, ", ")),
            TypeKind::Union(m) => format!("({})", join(m, ty, " | ")),
        };
        if t.nullable { format!("{base}?") } else { base }
    }

    fn typed(t: &Typed) -> String {
        match &t.ty {
            Some(t2) => format!("{}: {}", t.name.name, ty(t2)),
            None => t.name.name.clone(),
        }
    }

    fn field(f: &FieldDecl) -> String {
        format!("{}{}", if f.key.is_some() { "key " } else { "" }, typed(&f.decl))
    }

    fn binding(b: &Binding, keyword: &str) -> String {
        let prefix = match b.persist {
            Some((Persist::Temp, _)) => "temp ",
            Some((Persist::Store, _)) => "store ",
            Some((Persist::Disk, _)) => "disk ",
            None => "",
        };
        let pattern = match &b.pattern {
            Pattern::Name(t) => typed(t),
            Pattern::Tuple { items, .. } => format!("({})", join(items, typed, ", ")),
        };
        format!("{prefix}{keyword}{pattern} = {}", expr(&b.value))
    }

    fn arg(a: &Arg) -> String {
        match a {
            Arg::Positional(e) => expr(e),
            Arg::Keyword(k) => format!("{} = {}", k.name.name, expr(&k.value)),
            Arg::Option(o) => {
                let op = if o.op == OptionOp::Eq { "=" } else { "<=" };
                format!("@{} {op} {}", o.name.name, expr(&o.value))
            }
        }
    }

    fn grouping(g: &Grouping) -> String {
        match g {
            Grouping::GroupBy { columns, .. } => format!("group by {}", join(columns, path, ", ")),
            Grouping::GroupAll(_) => "group all".into(),
            Grouping::CogroupAll(_) => "cogroup all".into(),
            Grouping::CogroupBy { equalities, .. } => {
                format!("cogroup by {}", join(equalities, |e| join(&e.columns, path, " == "), " and "))
            }
        }
    }

    fn projection(i: &ProjectionItem) -> String {
        format!("{}{}{}", i.name.name, if i.optional.is_some() { "?" } else { "" }, alias(&i.alias))
    }

    fn expr(e: &Expr) -> String {
        match e {
            Expr::Literal(l) => match &l.value {
                LiteralValue::None => "none".into(),
                LiteralValue::Bool(b) => b.to_string(),
                LiteralValue::Int(v) => v.to_string(),
                LiteralValue::Float(v) => format!("{v:?}"),
                LiteralValue::Size(v) => format!("{v}B"),
                LiteralValue::Duration(v) => format!("{v:?}s"),
                LiteralValue::String(s) => format!("{s:?}"),
            },
            Expr::Path(p) => path(p),
            Expr::Call(c) => {
                let g = c.grouping.as_ref().map_or(String::new(), |g| format!(" [{}]", grouping(g)));
                format!("{}({}){g}", path(&c.callee), join(&c.args, arg, ", "))
            }
            Expr::Version { base, version, .. } => match version {
                Version::Name(i) => format!("{}@{}", expr(base), i.name),
                Version::Ref(s) => format!("{}@{:?}", expr(base), s.value),
            },
            Expr::List { items, .. } => format!(
                "[{}]",
                join(
                    items,
                    |i| match i {
                        ListItem::Expr(e) => expr(e),
                        ListItem::Spread { expr: e, .. } => format!("...{}", expr(e)),
                    },
                    ", "
                )
            ),
            Expr::Tuple { items, .. } if items.len() == 1 => format!("({},)", expr(&items[0])),
            Expr::Tuple { items, .. } => format!("({})", join(items, expr, ", ")),
            Expr::Record { members, .. } => {
                format!("{{{}}}", join(members, |m| format!("{}: {}", m.name.name, expr(&m.value)), ", "))
            }
            Expr::Sql(s) => format!(
                "sql`{}`",
                join(
                    &s.parts,
                    |p| match p {
                        SqlPart::Text(t, _) => t.clone(),
                        SqlPart::Splice { value, .. } => format!("${{{}}}", expr(value)),
                    },
                    ""
                )
            ),
            Expr::Loop(l) => {
                let args =
                    if l.args.is_empty() { String::new() } else { format!("({})", join(&l.args, arg, ", ")) };
                let until = l.until.as_ref().map_or(String::new(), |u| format!(" until {}", expr(u)));
                format!("loop{args}{until} {{ {} }}", join(&l.body, stmt, "; "))
            }
            Expr::Unary { op, expr: e, .. } => {
                format!("({}{})", if *op == UnaryOp::Not { "!" } else { "-" }, expr(e))
            }
            Expr::Binary { op, left, right, .. } => {
                let op = match op {
                    BinOp::Or => "||",
                    BinOp::And => "&&",
                    BinOp::Eq => "==",
                    BinOp::NotEq => "!=",
                    BinOp::Lt => "<",
                    BinOp::LtEq => "<=",
                    BinOp::Gt => ">",
                    BinOp::GtEq => ">=",
                    BinOp::Add => "+",
                    BinOp::Sub => "-",
                    BinOp::Mul => "*",
                    BinOp::Div => "/",
                };
                format!("({} {op} {})", expr(left), expr(right))
            }
            Expr::Pick { base, items, .. } => {
                format!("{} pick {{{}}}", expr(base), join(items, projection, ", "))
            }
            Expr::Omit { base, items, .. } => {
                format!("{} omit {{{}}}", expr(base), join(items, projection, ", "))
            }
            Expr::Extend { base, columns, .. } => {
                format!("{} extend {{ {} }}", expr(base), join(columns, |c| binding(c, ""), "; "))
            }
        }
    }

    fn stmt(s: &Stmt) -> String {
        match s {
            Stmt::Import(Import::Module { path, alias: a, .. }) => {
                format!("import {:?}{}", path.value, alias(a))
            }
            Stmt::Import(Import::Leaf { source, items, .. }) => {
                let source = match source {
                    LeafSource::Path(p) => format!("{:?}", p.value),
                    LeafSource::Package(p) => format!("pkg {:?}", p.value),
                };
                format!(
                    "from {source} import {}",
                    join(items, |i| format!("{}{}", i.name.name, alias(&i.alias)), ", ")
                )
            }
            Stmt::Type(t) => format!("type {} = {}", t.name.name, ty(&t.ty)),
            Stmt::External(e) => format!("external {}", typed(&e.decl)),
            Stmt::Fn(f) => format!(
                "fn {}({}) {{ {} }}",
                f.name.name,
                join(&f.params, |p| p.name.clone(), ", "),
                join(&f.body, stmt, "; ")
            ),
            Stmt::Tune(t) => format!(
                "tune {} {{ {} }}",
                join(&t.targets, path, ", "),
                join(&t.fields, |k| format!("{} = {}", k.name.name, expr(&k.value)), ", ")
            ),
            Stmt::Let(b) => binding(b, "let "),
            Stmt::Op(o) => format!(
                "{}{} {} = {}",
                if o.deterministic.is_some() { "deterministic " } else { "" },
                if o.kind == OpKind::Op { "op" } else { "actor" },
                o.name.name,
                expr(&o.constructor)
            ),
            Stmt::Return { value, .. } => format!("return {}", expr(value)),
        }
    }

    // ---- statements ----

    #[test]
    fn imports() {
        assert_eq!(
            stmts(
                "import \"types.tlane\"\n\
                 import \"models/*.tlane\" as models\n\
                 from \"ops/train.py\" import (\n  EmbedModel,\n  words as split_words,\n)\n\
                 from pkg \"lib.ops\" import f, g as h"
            ),
            [
                "import \"types.tlane\"",
                "import \"models/*.tlane\" as models",
                "from \"ops/train.py\" import EmbedModel, words as split_words",
                "from pkg \"lib.ops\" import f, g as h",
            ]
        );
        assert_eq!(msg("from \"a.py\" import"), "expected an import name, found end of input");
        assert_eq!(msg("from x import y"), "expected a file path or `pkg`, found identifier `x`");
    }

    #[test]
    fn types_share_one_expression_form() {
        assert_eq!(
            stmts(
                "type Clip { key id: str, note: str?\n tags: list[str?]? }\n\
                 type Event = A | B?\n\
                 type Deep = list[list[{ a: int }]]\n\
                 external clips: Clip\n\
                 external orders: prep.Order\n\
                 external grid: tensor[f32, 2, 2]\n\
                 external blob: { features: tensor\n key id: str }"
            ),
            [
                "type Clip = {key id: str, note: str?, tags: list[str?]?}",
                "type Event = (A | B?)",
                "type Deep = list[list[{a: int}]]",
                "external clips: Clip",
                "external orders: prep.Order",
                "external grid: tensor[f32, 2, 2]",
                "external blob: {features: tensor, key id: str}",
            ]
        );
        assert_eq!(msg("external x"), "expected `:` and a type, found end of input");
        assert_eq!(msg("type T int"), "expected `{` or `=`, found identifier `int`");
        assert_eq!(msg("type T { id }"), "expected `:` and a type, found `}`");
        assert_eq!(msg("type T = tensor[f32, x]"), "expected a dimension, found identifier `x`");
    }

    #[test]
    fn lets_with_prefixes_and_patterns() {
        assert_eq!(
            stmts(
                "let a = 1\n\
                 temp let b: int = 2\n\
                 store let (c, d) = f(x)\n\
                 disk let (m: Metric, k: Ckpt,) = g()\n\
                 let store = 3\n\
                 let disk = store"
            ),
            [
                "let a = 1",
                "temp let b: int = 2",
                "store let (c, d) = f(x)",
                "disk let (m: Metric, k: Ckpt) = g()",
                "let store = 3",
                "let disk = store",
            ]
        );
        assert_eq!(msg("temp x = 1"), "expected `let`, found identifier `x`");
        assert_eq!(msg("let () = 1"), "expected at least one name");
        assert_eq!(msg("let let = 1"), "expected a name, found `let`");
        assert_eq!(msg("store x = 1"), "expected a statement, found identifier `store`");
    }

    #[test]
    fn ops_and_actors() {
        assert_eq!(
            stmts(
                "op e = EmbedModel(model = name)\n\
                 deterministic actor s = Scorer(1)\n\
                 deterministic op x = Y()"
            ),
            [
                "op e = EmbedModel(model = name)",
                "deterministic actor s = Scorer(1)",
                "deterministic op x = Y()",
            ]
        );
        assert_eq!(msg("deterministic let x = 1"), "expected `op` or `actor`, found `let`");
    }

    #[test]
    fn functions_loops_and_returns() {
        assert_eq!(
            stmts("fn stage(src, n,) { let clips = f(src.path) return (clips, n) }"),
            ["fn stage(src, n) { let clips = f(src.path); return (clips, n) }"]
        );
        assert_eq!(
            ex("loop(max_iters = 3) until s.v >= 0.9 { let s = f(r) }"),
            "loop(max_iters = 3) until (s.v >= 0.9) { let s = f(r) }"
        );
        assert_eq!(ex("loop { return x }"), "loop { return x }");
        // Any statement parses in any body; the checker restricts them.
        assert_eq!(
            stmts("fn f() { import \"a.tlane\" type T = A | B return 1 }"),
            ["fn f() { import \"a.tlane\"; type T = (A | B); return 1 }"]
        );
        assert_eq!(msg("let r = loop(x group all) {}"), "a grouping clause is only allowed in a call");
    }

    #[test]
    fn tune_blocks() {
        assert_eq!(
            stmts(
                "tune * { retries = 3, timeout = 5m }\n\
                 tune a, models.*.e { batch = 64 persist = \"disk\" }"
            ),
            [
                "tune * { retries = 3, timeout = 300.0s }",
                "tune a, models.*.e { batch = 64, persist = \"disk\" }",
            ]
        );
    }

    // ---- expressions ----

    #[test]
    fn precedence_and_associativity() {
        assert_eq!(ex("a || b && c == d < e + f * -g"), "(a || (b && (c == (d < (e + (f * (-g)))))))");
        assert_eq!(ex("a - b - c"), "((a - b) - c)");
        assert_eq!(ex("!a == b"), "((!a) == b)");
        assert_eq!(ex("(a + b) * c"), "((a + b) * c)");
        assert_eq!(ex("500ms * w / 2"), "((0.5s * w) / 2)");
        assert_eq!(ex("32MB - 64KB"), "(33554432B - 65536B)");
        assert_eq!(ex("--1"), "(-(-1))");
    }

    #[test]
    fn literals_collections_and_spreads() {
        assert_eq!(ex("[...a.*.m, ...b, 1]"), "[...a.*.m, ...b, 1]");
        assert_eq!(ex("[]"), "[]");
        assert_eq!(ex("(a)"), "a");
        assert_eq!(ex("(a,)"), "(a,)");
        assert_eq!(ex("(a, b,)"), "(a, b)");
        assert_eq!(ex("{ id: \"e1\", n: none, ok: true }"), "{id: \"e1\", n: none, ok: true}");
        assert_eq!(ex("{}"), "{}");
        assert_eq!(ex("([...a, ...b]) pick { id, aug? }"), "[...a, ...b] pick {id, aug?}");
        assert_eq!(msg("let x = ()"), "empty parentheses are only allowed in calls and parameter lists");
        assert_eq!(msg("let x = [1, 2"), "unclosed `[`");
        assert_eq!(msg("let x = (1 2)"), "expected `,` or `)`, found number `2`");
    }

    #[test]
    fn postfix_chains() {
        assert_eq!(
            ex("t extend {\n\
                  temp a = f(t.x)\n\
                  store b: float = g(t.a)\n\
                  store = 1\n\
                  e = y\n\
                  (c, d) = h(t)\n\
                } pick { a as x, b? } omit { c }@v1"),
            "t extend { temp a = f(t.x); store b: float = g(t.a); store = 1; e = y; (c, d) = h(t) } \
             pick {a as x, b?} omit {c}@v1"
        );
        assert_eq!(ex("t@\"review/v1\""), "t@\"review/v1\"");
        assert_eq!(ex("f(x)@main"), "f(x)@main");
        assert_eq!(ex("t extend {}"), "t extend {  }");
        assert_eq!(msg("let x = t extend { a = 1"), "unclosed `{`");
    }

    #[test]
    fn calls_with_arguments_groupings_and_options() {
        assert_eq!(
            ex("f(a, k = 1, @batch<=32, @key=[\"a\", \"b\"])"),
            "f(a, k = 1, @batch <= 32, @key = [\"a\", \"b\"])"
        );
        assert_eq!(
            ex("dedup(clips, max = 4 group by clips.speaker, clips.lang, @batch=2)"),
            "dedup(clips, max = 4, @batch = 2) [group by clips.speaker, clips.lang]"
        );
        assert_eq!(
            ex("r(o.fee, p.amt cogroup by o.acct == p.acct and o.d == p.d == q.d)"),
            "r(o.fee, p.amt) [cogroup by o.acct == p.acct and o.d == p.d == q.d]"
        );
        assert_eq!(ex("g(t group all)"), "g(t) [group all]");
        assert_eq!(ex("g(a, b cogroup all,)"), "g(a, b) [cogroup all]");
        assert_eq!(ex("f(type = 1, group = 2)"), "f(type = 1, group = 2)");
        assert_eq!(
            ex("[secret(\"KEY\"), broadcast(s.value), latest(r.rate), jsonl(\"a.jsonl\")]"),
            "[secret(\"KEY\"), broadcast(s.value), latest(r.rate), jsonl(\"a.jsonl\")]"
        );
        assert_eq!(ex("models.*.f()"), "models.*.f()");
        assert_eq!(
            msg("let x = f(a group all, b)"),
            "expected an `@` option or `)` after the grouping clause, found identifier `b`"
        );
        assert_eq!(msg("let x = f(a group all, @x=1 group all)"), "a call takes one grouping clause");
        assert_eq!(msg("let x = f(a"), "unclosed `(`");
        assert_eq!(msg("let x = f(a b)"), "expected `,` or `)`, found identifier `b`");
        assert_eq!(msg("let x = f(@x 1)"), "expected `=` or `<=`, found number `1`");
        assert_eq!(msg("let x = f(a cogroup by o.a)"), "expected `==`, found `)`");
        assert_eq!(msg("let x = broadcast"), "expected an expression, found `broadcast`");
    }

    // ---- sql ----

    fn splices(src: &str) -> Vec<String> {
        let Expr::Sql(sql) = value(src) else { panic!("{src:?} is not sql") };
        sql.parts
            .iter()
            .filter_map(|p| match p {
                SqlPart::Splice { value, .. } => Some(expr(value)),
                SqlPart::Text(..) => None,
            })
            .collect()
    }

    #[test]
    fn sql_splices_skip_quotes_comments_and_dollar_strings() {
        let src = "sql`SELECT ${t.a}, '${x}', \"${y}\" -- ${z}\n /* ${w} /* ${v} */ */ FROM ${t} \
                   WHERE n > ${-2KB} AND s = ${\"it's\"}`";
        assert_eq!(splices(src), ["t.a", "t", "(-2048B)", "\"it's\""]);
        assert_eq!(splices("sql`SELECT $$ ${a} $$, $tag$ ${b} $tag$, $1, ${c}`"), ["c"]);
        assert_eq!(splices("sql`SELECT 'it''s ${a}', ${b} \\` ${c}`"), ["b", "c"]);
        assert_eq!(
            ex("sql`SELECT * FROM ${t} WHERE a = ${none}` extend { b = f(x) }"),
            "sql`SELECT * FROM ${t} WHERE a = ${none}` extend { b = f(x) }"
        );
        assert_eq!(msg("let x = sql`${}`"), "empty `${}` splice");
        assert_eq!(msg("let x = sql`${a`"), "unterminated `${` splice");
        assert_eq!(msg("let x = sql`${a b}`"), "expected `}` after the splice value, found identifier `b`");
        assert_eq!(msg("let x = `SELECT 1`"), "a template needs the `sql` prefix");
        assert_eq!(msg("let x = sql 1"), "expected a template after `sql`, found number `1`");
    }

    #[test]
    fn sql_parts_keep_source_spans() {
        let src = "let x = sql`SELECT ${t.a} FROM t`";
        let Stmt::Let(b) = &module(src).stmts[0] else { panic!() };
        let Expr::Sql(sql) = &b.value else { panic!() };
        let spans: Vec<&str> = sql
            .parts
            .iter()
            .map(|p| match p {
                SqlPart::Text(_, s) | SqlPart::Splice { span: s, .. } => &src[s.0..s.1],
            })
            .collect();
        assert_eq!(spans, ["SELECT ", "${t.a}", " FROM t"]);
        assert_eq!(&src[sql.span.0..sql.span.1], "sql`SELECT ${t.a} FROM t`");
    }

    // ---- spans and errors ----

    #[test]
    fn spans_cover_their_source() {
        let src = "temp let (a, b: T) = f(x.y, k = 1) extend { c = 1 }";
        let Stmt::Let(b) = &module(src).stmts[0] else { panic!() };
        let text = |s: Span| &src[s.0..s.1];
        assert_eq!(text(b.span), src);
        assert_eq!(b.persist.map(|(_, s)| text(s)), Some("temp"));
        let Pattern::Tuple { items, span } = &b.pattern else { panic!() };
        assert_eq!(text(*span), "(a, b: T)");
        assert_eq!(text(items[1].span), "b: T");
        let Expr::Extend { base, span, .. } = &b.value else { panic!() };
        assert_eq!(text(*span), "f(x.y, k = 1) extend { c = 1 }");
        let Expr::Call(call) = base.as_ref() else { panic!() };
        assert_eq!(text(call.span), "f(x.y, k = 1)");
        assert_eq!(text(call.callee.span), "f");
        let Arg::Keyword(k) = &call.args[1] else { panic!() };
        assert_eq!(text(k.span), "k = 1");
    }

    #[test]
    fn errors_point_at_the_offending_token() {
        let e = err("let x = ");
        assert_eq!((e.message.as_str(), e.span), ("expected an expression, found end of input", Span(8, 8)));
        let e = err("fn f() { let a = 1");
        assert_eq!((e.message.as_str(), e.span), ("unclosed `{`", Span(7, 8)));
        let e = err("let = 1");
        assert_eq!((e.message.as_str(), e.span), ("expected a name, found `=`", Span(4, 5)));
        assert_eq!(msg("\"x\""), "expected a statement, found string \"x\"");
        assert_eq!(msg("let x = 1 ."), "expected a statement, found `.`");
        assert_eq!(msg("let x = a."), "expected a name after `.`, found end of input");
        let deep = format!("let x = {}1{}", "(".repeat(200), ")".repeat(200));
        assert_eq!(msg(&deep), "nested too deeply");
        assert_eq!(msg(&format!("let x = {}1", "-".repeat(200))), "nested too deeply");
    }

    #[test]
    fn truncated_input_errors_without_panicking() {
        for src in [
            include_str!("../../../examples/pipeline.tlane"),
            include_str!("../../../examples/review.tlane"),
            include_str!("../../../examples/reports.tlane"),
        ] {
            for (end, _) in src.char_indices() {
                let _ = parse(&src[..end]);
            }
        }
    }

    #[test]
    fn reference_project_parses() {
        for (name, src) in [
            ("pipeline.tlane", include_str!("../../../examples/pipeline.tlane")),
            ("types.tlane", include_str!("../../../examples/types.tlane")),
            ("review.tlane", include_str!("../../../examples/review.tlane")),
            ("reports.tlane", include_str!("../../../examples/reports.tlane")),
            ("models/bge.tlane", include_str!("../../../examples/models/bge.tlane")),
            ("models/compact.tlane", include_str!("../../../examples/models/compact.tlane")),
        ] {
            if let Err(e) = parse(src) {
                panic!("{name}:\n{}", e.format(src));
            }
        }
        let pipeline = stmts(include_str!("../../../examples/pipeline.tlane"));
        assert!(
            pipeline.contains(
                &"let curated_clips = speaker_quota_dedup(audio_clips, max_per_speaker = 4) \
              [group by audio_clips.speaker]"
                    .to_owned()
            )
        );
        assert!(
            pipeline.contains(
                &"let (sft_metrics: MetricRecord, base_ckpts: CheckpointRecord) = \
              trainer(sft_batches.value, steps = 12) [group all]"
                    .to_owned()
            )
        );
    }
}
