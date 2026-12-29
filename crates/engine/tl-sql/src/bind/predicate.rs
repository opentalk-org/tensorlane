//! Cache predicates: one expression over its target, plus the stored tables that
//! its subqueries name.
use crate::selection::Names;
use datafusion::sql::sqlparser::{
    ast::{self, Query, SetExpr, TableFactor, VisitMut, VisitorMut},
    dialect::GenericDialect,
    parser::{Parser, ParserOptions},
    tokenizer::Token,
};
use std::ops::ControlFlow;
use tl_core::{Error, Result, Set, invalid};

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
