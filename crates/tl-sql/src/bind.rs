//! SQL is parsed before binding values. A text parameter never becomes SQL
//! syntax, an identifier, a file name or a choice of historical snapshot.
use super::schema::Tables;
use datafusion::{
    common::TableReference,
    sql::sqlparser::{
        ast::{
            self, DescribeAlias, Ident, Query, Select, SetExpr, Statement, TableFactor, Value, ValueWithSpan,
            VisitMut, VisitorMut,
        },
        dialect::GenericDialect,
        keywords::Keyword,
        parser::Parser,
        tokenizer::{Token, TokenWithSpan, Tokenizer},
    },
};
use std::ops::ControlFlow;
use tl_api::{Parameters, Scalar};
use tl_core::{Error, Result, Set, invalid};

pub(super) fn statement(request: &tl_api::Query, tables: &Tables<'_>, pipeline: bool) -> Result<Statement> {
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
    let args = &request.parameters;
    if !args.named.is_empty() && !args.positional.is_empty() {
        return Err(invalid("use either positional or named SQL parameters"));
    }
    let mut bind = Bind { tables, pipeline, args, next: 0, positions: Set::new(), names: Set::new() };
    if let ControlFlow::Break(error) = query.visit(&mut bind) {
        return Err(error);
    }
    if bind.positions.len() != args.positional.len() || bind.names.len() != args.named.len() {
        return Err(invalid("unused SQL parameter"));
    }
    Ok(statement)
}

struct Bind<'a> {
    tables: &'a Tables<'a>,
    pipeline: bool,
    args: &'a Parameters,
    next: usize,
    positions: Set<usize>,
    names: Set<String>,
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
            || !matches!(&*q.body, SetExpr::Select(_) | SetExpr::Query(_) | SetExpr::SetOperation { .. })
            || (self.pipeline && matches!(&*q.body, SetExpr::SetOperation { .. }))
        {
            return ControlFlow::Break(invalid("expected a read-only non-recursive SELECT"));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, _: &mut Statement) -> ControlFlow<Error> {
        ControlFlow::Break(invalid("nested SQL commands are forbidden"))
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
        match factor {
            TableFactor::Table { args: None, version: None, .. }
            | TableFactor::Derived { lateral: false, .. }
            | TableFactor::NestedJoin { .. } => ControlFlow::Continue(()),
            _ => ControlFlow::Break(invalid("expected a bound SQL table or subquery")),
        }
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Error> {
        if self.pipeline
            && let ast::Expr::Function(f) = expr
            && f.name.to_string().eq_ignore_ascii_case("unnest")
        {
            return ControlFlow::Break(invalid("UNNEST is not a pipeline SELECT"));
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
        if !self.pipeline
            && let Err(error) = hide_system(select, self.tables)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }
}

fn table_name(name: &ast::ObjectName) -> Option<TableReference> {
    let part = |i: usize| name.0[i].as_ident().map(|n| n.value.as_str());
    match name.0.len() {
        1 => Some(TableReference::bare(part(0)?)),
        2 => Some(TableReference::partial(part(0)?, part(1)?)),
        _ => None,
    }
}

// System fields supplied by the owner remain addressable by explicit name.
// Add exclusions to the current SELECT only, respecting qualified stars.
fn hide_system(select: &mut Select, tables: &Tables<'_>) -> Result<()> {
    use ast::{ExcludeSelectItem, SelectItem, SelectItemQualifiedWildcardKind};
    for item in &mut select.projection {
        let (qualifier, options) = match item {
            SelectItem::Wildcard(o) => (None, o),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                (n.0.last().and_then(|p| p.as_ident()).map(|i| i.value.as_str()), o)
            }
            _ => continue,
        };
        let mut hidden = Set::new();
        for from in &select.from {
            for factor in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
                let TableFactor::Table { name, alias, .. } = factor else { continue };
                let Some(key) = table_name(name) else { continue };
                if qualifier.is_some_and(|q| q != alias.as_ref().map_or(key.table(), |a| &a.name.value)) {
                    continue;
                }
                let Some(table) = tables.resolve(&key)? else { continue };
                for field in table.schema().fields() {
                    if matches!(
                        field.name().as_str(),
                        "_id" | "_pos" | "_job" | "_parent" | "_call" | "_cursor" | "_source"
                    ) {
                        hidden.insert(field.name().clone());
                    }
                }
            }
        }
        if hidden.is_empty() {
            continue;
        }
        let mut names = match options.opt_exclude.take() {
            None => Vec::new(),
            Some(ExcludeSelectItem::Single(n)) => vec![n],
            Some(ExcludeSelectItem::Multiple(ns)) => ns,
        };
        for name in hidden {
            let id = Ident::new(name);
            if let Some(except) = &mut options.opt_except {
                if except.first_element != id && !except.additional_elements.contains(&id) {
                    except.additional_elements.push(id)
                }
            } else {
                let id = id.into();
                if !names.contains(&id) {
                    names.push(id)
                }
            }
        }
        if !names.is_empty() {
            options.opt_exclude = Some(ExcludeSelectItem::Multiple(names))
        }
    }
    Ok(())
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
pub fn predicate_inputs(sql: &str) -> Result<Set<String>> {
    let parse = |err| invalid(format!("invalid cache predicate: {err}"));
    let mut parser = Parser::new(&GenericDialect).try_with_sql(sql).map_err(parse)?;
    let expr = parser.parse_expr().map_err(parse)?;
    if parser.peek_token().token != Token::EOF {
        return Err(invalid("expected one cache predicate"));
    }
    let mut tables = Set::new();
    let visit = ast::visit_relations(&expr, |name| {
        if let [part] = &name.0[..]
            && let Some(id) = part.as_ident()
        {
            if id.value == "__target" {
                return ControlFlow::Break(invalid("expected a stored file.tlane:table in subquery"));
            }
            if id.value.contains(".tlane:") {
                tables.insert(id.value.clone());
            }
        }
        ControlFlow::Continue(())
    });
    if let ControlFlow::Break(error) = visit {
        return Err(error);
    }
    Ok(tables)
}
