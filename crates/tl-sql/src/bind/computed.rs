//! Which columns of an answer a query computed. Every other column holds
//! only values of a table's own column, so a stored file in it was read
//! from a row and not made from its address.
use datafusion::sql::sqlparser::ast::{self, SelectItem, SetExpr, TableFactor, VisitMut, VisitorMut};
use std::{convert::Infallible, ops::ControlFlow};
use tl_core::Set;

/// Names count wherever they appear, so an unclear query computes too much
/// and never too little.
#[derive(Default)]
pub(super) struct Computed {
    names: Set<String>,
    /// Plain columns under a new name, with every part of the old one.
    renamed: Vec<(Vec<String>, Option<String>)>,
    /// A form whose columns this does not follow, such as a UNION.
    unclear: bool,
    /// Inside an expression, whose own column is computed anyway.
    expressions: usize,
}

impl Computed {
    /// `AS t(a, b)` names columns by position.
    fn table(&mut self, alias: Option<&ast::TableAlias>) {
        self.unclear |= self.expressions == 0 && alias.is_some_and(|alias| !alias.columns.is_empty());
    }

    fn select(&mut self, select: &ast::Select) {
        if self.expressions != 0 {
            return;
        }
        self.unclear |= !select.lateral_views.is_empty();
        for item in &select.projection {
            let (expr, name) = match item {
                SelectItem::UnnamedExpr(expr) => (expr, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
                SelectItem::Wildcard(options)
                | SelectItem::QualifiedWildcard(
                    ast::SelectItemQualifiedWildcardKind::ObjectName(_),
                    options,
                ) if options.opt_replace.is_none()
                    && options.opt_rename.is_none()
                    && options.opt_alias.is_none() =>
                {
                    continue;
                }
                _ => {
                    self.unclear = true;
                    continue;
                }
            };
            match (expr, name) {
                (ast::Expr::Identifier(id), name) => self.renamed.push((vec![id.value.clone()], name)),
                (ast::Expr::CompoundIdentifier(ids), name) => {
                    self.renamed.push((ids.iter().map(|id| id.value.clone()).collect(), name));
                }
                (_, Some(name)) => {
                    self.names.insert(name);
                }
                // The engine names it.
                (_, None) => self.unclear = true,
            }
        }
    }

    fn finish(mut self) -> Option<Set<String>> {
        loop {
            let known = self.names.len();
            for (parts, name) in &self.renamed {
                if parts.iter().any(|part| self.names.contains(part)) {
                    match name {
                        Some(name) => _ = self.names.insert(name.clone()),
                        // A field of a computed value has a name of its own.
                        None => self.unclear |= parts.len() > 1,
                    }
                }
            }
            if self.names.len() == known {
                return (!self.unclear).then_some(self.names);
            }
        }
    }
}

/// The computed columns by name, or None when any column may be.
pub(super) fn computed(query: &mut ast::Query) -> Option<Set<String>> {
    let mut computed = Computed::default();
    let ControlFlow::Continue(()) = query.visit(&mut computed);
    computed.finish()
}

impl VisitorMut for Computed {
    type Break = Infallible;

    fn pre_visit_expr(&mut self, _: &mut ast::Expr) -> ControlFlow<Infallible> {
        self.expressions += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &mut ast::Expr) -> ControlFlow<Infallible> {
        self.expressions -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<Infallible> {
        if self.expressions == 0 {
            self.unclear |= !matches!(&*query.body, SetExpr::Select(_) | SetExpr::Query(_));
            query.with.iter().flat_map(|with| &with.cte_tables).for_each(|cte| self.table(Some(&cte.alias)));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<Infallible> {
        self.select(select);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Infallible> {
        if let TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::NestedJoin { alias, .. } = factor
        {
            self.table(alias.as_ref());
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use crate::PreparedQuery;

    fn computed(statement: &str) -> Option<String> {
        let query = tl_api::Query { statement: statement.into(), parameters: Default::default() };
        let names = PreparedQuery::parse(&query).unwrap().computed().cloned();
        names.map(|names| names.into_iter().collect::<Vec<_>>().join(" "))
    }

    #[test]
    fn only_columns_copied_from_a_table_are_not_computed() {
        for (statement, expected) in [
            (r#"SELECT * FROM "a:t""#, Some("")),
            (
                r#"SELECT f, t.f AS g, length(x) AS n FROM "a:t" AS t WHERE id = (SELECT max(id) FROM "a:t")"#,
                Some("n"),
            ),
            (r#"SELECT f FROM (SELECT f, row_number() OVER () AS r FROM "a:t") WHERE r = 1"#, Some("r")),
            (r#"WITH q AS (SELECT X'00' AS a, f FROM "a:t") SELECT a AS b, f FROM q"#, Some("a b")),
            (r#"SELECT c AS d FROM (SELECT b AS c FROM (SELECT X'00' AS b FROM "a:t"))"#, Some("b c d")),
            (r#"SELECT s.f AS g FROM (SELECT named_struct('f', X'00') AS s FROM "a:t")"#, Some("g s")),
            (r#"SELECT s.f FROM (SELECT named_struct('f', X'00') AS s FROM "a:t")"#, None),
            (r#"SELECT f, X'00' FROM "a:t""#, None),
            (r#"SELECT f FROM "a:t" UNION ALL SELECT X'00'"#, None),
            (r#"SELECT f FROM (SELECT X'00' AS a FROM "a:t") AS q(f)"#, None),
            (r#"WITH q(f) AS (SELECT X'00' AS a FROM "a:t") SELECT f FROM q"#, None),
            (r#"SELECT f FROM (VALUES (X'00')) AS q(f)"#, None),
            (r#"SELECT * REPLACE (X'00' AS f) FROM "a:t""#, None),
            (r#"SELECT * RENAME (x AS f) FROM "a:t""#, None),
        ] {
            assert_eq!(computed(statement).as_deref(), expected, "{statement}");
        }
    }
}
