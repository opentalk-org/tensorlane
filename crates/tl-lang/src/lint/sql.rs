use crate::Diagnostics;
use sqlparser::{
    ast::{BinaryOperator as Op, Expr, JoinOperator, Query, Select, Spanned, TableFactor, Visit, Visitor},
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::{Location, Token},
};
use std::ops::ControlFlow;

pub(super) fn check(
    file: &str,
    src: &str,
    base: usize,
    out: &mut Diagnostics,
    uses: &mut crate::Set<String>,
) {
    // Substitute a single identifier for each interpolation while retaining
    // original token locations. Quoted SQL text and comments are opaque.
    let mut tokens = Vec::new();
    if crate::query::sql_tokens(src, &mut tokens).is_err() {
        return;
    }
    let mut input = tokens.into_iter();
    let mut bound = Vec::new();
    while let Some(mut item) = input.next() {
        if matches!(&item.token, Token::Placeholder(p) if p == "$") {
            let mut first = true;
            for t in input.by_ref() {
                if t.token == Token::RBrace {
                    break;
                }
                if first && let Token::Word(id) = t.token {
                    if id.quote_style.is_none() {
                        uses.insert(id.value);
                    }
                    first = false;
                }
            }
            item.token = Token::make_word("input", Some('"'));
        }
        bound.push(item);
    }
    if let Ok(statements) = Parser::new(&GenericDialect).with_tokens_with_locations(bound).parse_statements()
    {
        let mut visitor = Warnings { file, src, base, out };
        let _ = statements.visit(&mut visitor);
    }
}

struct Warnings<'a> {
    file: &'a str,
    src: &'a str,
    base: usize,
    out: &'a mut Diagnostics,
}
impl Warnings<'_> {
    fn warn(&mut self, pos: Location, code: &'static str, message: impl Into<String>) {
        let at = crate::diagnostics::offset(self.src, pos.line as usize, pos.column as usize);
        self.out.warn(self.file, self.base + at, code, message);
    }
}

fn alias(table: &TableFactor) -> Option<&sqlparser::ast::Ident> {
    match table {
        TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } => {
            alias.as_ref().map(|a| &a.name)
        }
        _ => None,
    }
}

// Prove that the predicate cannot be TRUE on a null-extended row. Avoid
// guessing about functions, null-safe comparison, subqueries or other tables.
fn rejects(expr: &Expr, name: &str) -> bool {
    fn column(e: &Expr, name: &str) -> bool {
        matches!(e,Expr::CompoundIdentifier(ids) if ids.len()==2 && ids[0].value == name)
    }
    match expr {
        Expr::Nested(e) => rejects(e, name),
        Expr::IsNotNull(e) | Expr::IsTrue(e) | Expr::IsFalse(e) => column(e, name),
        Expr::Between { expr, .. } | Expr::InList { expr, .. } | Expr::Like { expr, .. } => {
            column(expr, name)
        }
        Expr::BinaryOp { left, op, right } => match op {
            Op::And => rejects(left, name) || rejects(right, name),
            Op::Or => rejects(left, name) && rejects(right, name),
            Op::Eq | Op::NotEq | Op::Gt | Op::Lt | Op::GtEq | Op::LtEq => {
                column(left, name) || column(right, name)
            }
            _ => false,
        },
        _ => column(expr, name),
    }
}
impl Visitor for Warnings<'_> {
    type Break = ();
    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
        if let Some(id) = alias(t)
            && id.value.len() == 1
            && id.value.as_bytes()[0].is_ascii_alphabetic()
        {
            self.warn(
                id.span.start,
                "short-sql-alias",
                format!("use a descriptive table alias for {}", id.value),
            );
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if q.order_by.is_none() && (q.limit_clause.is_some() || q.fetch.is_some()) {
            self.warn(
                q.span().start,
                "unordered-limit",
                "LIMIT or OFFSET without ORDER BY may select different rows across runs",
            );
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if let Some(filter) = &select.selection {
            for join in select.from.iter().flat_map(|t| &t.joins) {
                if matches!(join.join_operator, JoinOperator::Left(_) | JoinOperator::LeftOuter(_))
                    && let Some(id) = alias(&join.relation)
                    && rejects(filter, &id.value)
                {
                    self.warn(filter.span().start,"filtered-left-join",
                        format!("WHERE drops unmatched rows of the LEFT JOIN to {id}. Move the predicate to ON to keep them or use INNER JOIN"));
                }
            }
        }
        ControlFlow::Continue(())
    }
}
