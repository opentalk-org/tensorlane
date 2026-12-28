//! SQL is parsed before binding values. A text parameter never becomes SQL
//! syntax, an identifier, a file name or a choice of historical snapshot.
use super::selection::{Names, PreparedQuery};
use datafusion::sql::sqlparser::{
    ast::{
        self, DescribeAlias, Query, Select, SetExpr, Statement, TableFactor, Value, ValueWithSpan, VisitMut,
        VisitorMut,
    },
    dialect::GenericDialect,
    keywords::Keyword,
    parser::{Parser, ParserOptions},
    tokenizer::{Token, TokenWithSpan, Tokenizer},
};
use std::ops::ControlFlow;
use tl_api::{Parameters, Scalar};
use tl_core::{Error, Result, Set, invalid};
mod computed;
mod system;
use system::System;

pub(super) fn statement(request: &tl_api::Query, pipeline: bool) -> Result<PreparedQuery> {
    let dialect = GenericDialect;
    let mut tokens = Tokenizer::new(&dialect, &request.statement)
        .tokenize_with_location()
        .map_err(|e| invalid(format!("SQL: {e}")))?;
    if !pipeline {
        versions(&mut tokens)?;
    }
    let statements = Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| invalid(format!("SQL: {e}")))?;
    let [mut statement]: [Statement; 1] =
        statements.try_into().map_err(|_| invalid("expected one SQL statement"))?;
    tl_syntax::regroup_sql(&mut statement);
    let query = match &mut statement {
        Statement::Query(q) => q,
        Statement::Explain {
            describe_alias: DescribeAlias::Explain,
            analyze: false,
            statement,
            options: None,
            ..
        } if !pipeline => {
            let Statement::Query(q) = statement.as_mut() else {
                return Err(invalid("EXPLAIN requires a SELECT"));
            };
            q
        }
        _ => return Err(invalid("expected a read-only SELECT")),
    };
    // VALUES can supply rows to a SELECT without becoming a command. A
    // parenthesized query or the first arm of a set operation is still the root.
    let mut root = query.body.as_ref();
    loop {
        root = match root {
            SetExpr::Query(q) => q.body.as_ref(),
            SetExpr::SetOperation { left, .. } => left.as_ref(),
            SetExpr::Select(_) => break,
            _ => return Err(invalid("expected a read-only SELECT")),
        };
    }
    let args = &request.parameters;
    if !args.named.is_empty() && !args.positional.is_empty() {
        return Err(invalid("use either positional or named SQL parameters"));
    }
    let mut bind = Bind {
        inputs: Names::default(),
        pipeline,
        args,
        next: 0,
        positions: Set::new(),
        names: Set::new(),
        system: System::default(),
    };
    if let ControlFlow::Break(error) = query.visit(&mut bind) {
        return Err(error);
    }
    if bind.positions.len() != args.positional.len() || bind.names.len() != args.named.len() {
        return Err(invalid("unused SQL parameter"));
    }
    let computed = computed::computed(query);
    crate::windows::expand(query)?;
    let System { writers, parents, identities } = bind.system;
    Ok(PreparedQuery { statement, inputs: bind.inputs.tables, writers, parents, identities, computed })
}

struct Bind<'a> {
    inputs: Names,
    pipeline: bool,
    args: &'a Parameters,
    next: usize,
    positions: Set<usize>,
    names: Set<String>,
    system: System,
}

impl Bind<'_> {
    fn value(&mut self, parameter: &str) -> Result<Value> {
        let missing = || invalid(format!("missing SQL parameter {parameter}"));
        let scalar = if parameter == "?" {
            if self.positions.len() != self.next {
                return Err(invalid("mixed numbered and anonymous parameters"));
            }
            let i = self.next;
            self.next += 1;
            self.positions.insert(i);
            self.args.positional.get(i)
        } else if let Some(number) =
            parameter.strip_prefix('$').filter(|n| n.bytes().all(|b| b.is_ascii_digit()))
        {
            if self.next != 0 {
                return Err(invalid("mixed numbered and anonymous parameters"));
            }
            let i = number.parse::<usize>().ok().and_then(|v| v.checked_sub(1)).ok_or_else(missing)?;
            self.positions.insert(i);
            self.args.positional.get(i)
        } else {
            let key = parameter.strip_prefix([':', '$']).filter(|s| !s.is_empty()).ok_or_else(missing)?;
            self.names.insert(key.to_owned());
            self.args.named.get(key)
        }
        .ok_or_else(missing)?;
        Ok(match scalar {
            Scalar::Null => Value::Null,
            Scalar::Bool(v) => Value::Boolean(*v),
            Scalar::Int(v) => Value::Number(v.to_string(), false),
            Scalar::Float(v) if v.is_finite() => Value::Number(format!("{v:?}"), false),
            Scalar::Float(_) => return Err(invalid("non-finite SQL parameter")),
            Scalar::Text(s) => Value::SingleQuotedString(s.clone()),
        })
    }
}

impl VisitorMut for Bind<'_> {
    type Break = Error;
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if !q.locks.is_empty()
            || q.with.as_ref().is_some_and(|w| w.recursive)
            || !q.pipe_operators.is_empty()
            || !matches!(
                &*q.body,
                SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Query(_) | SetExpr::SetOperation { .. }
            )
            || (self.pipeline && matches!(&*q.body, SetExpr::SetOperation { .. }))
        {
            return ControlFlow::Break(invalid("expected a read-only non-recursive SELECT"));
        }
        if !self.pipeline {
            self.inputs.scope.enter(q);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        if !self.pipeline {
            self.inputs.scope.exit();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, _: &mut Statement) -> ControlFlow<Error> {
        ControlFlow::Break(invalid("nested SQL commands are forbidden"))
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
        match factor {
            TableFactor::Table { name, args: None, version: None, .. } => {
                if !self.pipeline
                    && let Err(e) = self.inputs.record(name)
                {
                    return ControlFlow::Break(e);
                }
                ControlFlow::Continue(())
            }
            // Only pure, lazy generators may bypass a catalog binding. A
            // general UDTF can open files or networks outside the scan grant.
            TableFactor::Table { name, args: Some(_), version: None, .. }
                if !self.pipeline
                    && matches!(name.0.as_slice(), [ast::ObjectNamePart::Identifier(id)]
                    if id.value.eq_ignore_ascii_case("generate_series") || id.value.eq_ignore_ascii_case("range")) =>
            {
                ControlFlow::Continue(())
            }
            TableFactor::Derived { lateral: false, .. } => ControlFlow::Continue(()),
            TableFactor::NestedJoin { table_with_joins, .. } => {
                self.system.joins(&table_with_joins.joins);
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break(invalid("expected a bound SQL table or subquery")),
        }
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Error> {
        match expr {
            ast::Expr::Identifier(id) => self.system.column(id),
            ast::Expr::CompoundIdentifier(ids) => {
                ids.last().into_iter().for_each(|id| self.system.column(id))
            }
            _ => {}
        }
        if self.pipeline
            && let ast::Expr::Function(f) = expr
            && let [ast::ObjectNamePart::Identifier(id)] = f.name.0.as_slice()
            && (id.value.eq_ignore_ascii_case("unnest") || id.value.eq_ignore_ascii_case("unnest_outer"))
        {
            return ControlFlow::Break(invalid("UNNEST is not a pipeline SELECT"));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Error> {
        // DataFusion cannot unify Null with some binary and struct layouts.
        // A bare NULL can never win COALESCE. Keep typed expressions, the
        // order of all other arguments and the original all-NULL case.
        if let ast::Expr::Function(f) = expr
            && let [ast::ObjectNamePart::Identifier(id)] = f.name.0.as_slice()
            && id.quote_style.is_none()
            && id.value.eq_ignore_ascii_case("coalesce")
            && let ast::FunctionArguments::List(args) = &mut f.args
        {
            let keep = |arg: &ast::FunctionArg| {
                let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(value)) = arg else {
                    return true;
                };
                let mut value = value;
                while let ast::Expr::Nested(inner) = value {
                    value = inner;
                }
                !matches!(value, ast::Expr::Value(ValueWithSpan { value: Value::Null, .. }))
            };
            if args.args.iter().any(keep) {
                args.args.retain(keep);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<Error> {
        if let Value::Placeholder(name) = &value.value {
            match self.value(name) {
                Ok(literal) => value.value = literal,
                Err(e) => return ControlFlow::Break(e),
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Error> {
        if select.into.is_some() {
            return ControlFlow::Break(invalid("SELECT INTO is forbidden"));
        }
        select.from.iter().for_each(|from| self.system.joins(&from.joins));
        for item in &select.projection {
            if let ast::SelectItem::Wildcard(options) | ast::SelectItem::QualifiedWildcard(_, options) = item
            {
                self.system.wildcard(options);
            }
        }
        ControlFlow::Continue(())
    }
}

// GenericDialect has no FOR VERSION AS OF form. Normalize only this
// token sequence to an exact caller-bound qualifier. Literals, comments
// and parameter values are never reparsed as SQL.
fn versions(tokens: &mut Vec<TokenWithSpan>) -> Result<()> {
    let keyword = |t: &TokenWithSpan| match &t.token {
        Token::Word(w) => Some(w.keyword),
        _ => None,
    };
    if !tokens.iter().any(|t| keyword(t) == Some(Keyword::VERSION)) {
        return Ok(());
    }
    tokens.retain(|t| !matches!(t.token, Token::Whitespace(_)));
    let mut i = 0;
    while i + 5 < tokens.len() {
        if !matches!(tokens[i].token, Token::Word(_))
            || !tokens[i + 1..i + 5].iter().filter_map(keyword).eq([
                Keyword::FOR,
                Keyword::VERSION,
                Keyword::AS,
                Keyword::OF,
            ])
        {
            i += 1;
            continue;
        }
        let name = match &tokens[i + 5].token {
            Token::Word(word) => &word.value,
            Token::SingleQuotedString(s) | Token::Number(s, _) => s,
            _ => return Err(invalid("expected a bound SQL version name")),
        };
        let qualifier = TokenWithSpan::new(Token::make_word(name, Some('"')), tokens[i + 5].span);
        let table = tokens[i].clone();
        tokens.splice(i..i + 6, [qualifier, TokenWithSpan::wrap(Token::Period), table]);
        i += 3;
    }
    Ok(())
}

/// Parse exactly one expression before embedding it in a filter. Only qualified
/// table paths are external bindings. DataFusion resolves CTEs and local names.
pub fn predicate_inputs(target: &str, sql: &str, alias: &str) -> Result<(Set<String>, Option<String>)> {
    let parse = |err| invalid(format!("invalid cache predicate: {err}"));
    // The renamed predicate is printed again. Strings print exactly only when
    // they keep the spelling of the source.
    let mut parser = Parser::new(&GenericDialect)
        .with_options(ParserOptions::new().with_unescape(false))
        .try_with_sql(sql)
        .map_err(parse)?;
    let mut expr = parser.parse_expr().map_err(parse)?;
    if parser.peek_token().token != Token::EOF {
        return Err(invalid("expected one cache predicate"));
    }
    tl_syntax::regroup_sql(&mut expr);
    let mut refs = Predicate { target, alias, inputs: Names::default(), shadowed: 0, renamed: false };
    if let ControlFlow::Break(error) = expr.visit(&mut refs) {
        return Err(error);
    }
    let mut names = Set::new();
    for input in refs.inputs.tables {
        if input.schema().is_some() || !input.table().contains(".tlane:") {
            return Err(invalid("expected a stored file.tlane:table in subquery"));
        }
        names.insert(input.table().to_owned());
    }
    Ok((names, refs.renamed.then(|| expr.to_string())))
}

struct Predicate<'a> {
    target: &'a str,
    alias: &'a str,
    inputs: Names,
    shadowed: usize,
    renamed: bool,
}

// Within one SELECT a table or local alias can hide the outer
// target. Anonymous nested joins introduce all their component names.
fn hides(target: &str, from: &ast::TableWithJoins) -> bool {
    std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)).any(|factor| match factor {
        TableFactor::Table { alias: None, name, .. } => {
            name.0.last().and_then(|part| part.as_ident()).is_some_and(|id| id.value == target)
        }
        TableFactor::Table { alias: Some(a), .. }
        | TableFactor::Derived { alias: Some(a), .. }
        | TableFactor::NestedJoin { alias: Some(a), .. } => a.name.value == target,
        TableFactor::NestedJoin { alias: None, table_with_joins } => hides(target, table_with_joins),
        _ => false,
    })
}

impl VisitorMut for Predicate<'_> {
    type Break = Error;

    fn pre_visit_relation(&mut self, name: &mut ast::ObjectName) -> ControlFlow<Error> {
        if let Err(e) = self.inputs.record(name) {
            return ControlFlow::Break(e);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        self.inputs.scope.enter(q);
        if self.shadowed != 0
            || matches!(&*q.body, SetExpr::Select(select)
                if select.from.iter().any(|from| hides(self.target, from)))
        {
            self.shadowed += 1;
        }
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.inputs.scope.exit();
        self.shadowed = self.shadowed.saturating_sub(1);
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Error> {
        if self.shadowed == 0
            && let ast::Expr::CompoundIdentifier(ids) = expr
            && ids.len() == 2
            && ids[0].value == self.target
        {
            ids[0] = ast::Ident::new(self.alias);
            self.renamed = true;
        }
        ControlFlow::Continue(())
    }
}
