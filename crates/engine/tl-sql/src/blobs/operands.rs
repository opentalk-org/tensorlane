//! Syntactic gate: may a blob column reach a function or operator argument?
//! Such an operation would read the 52 descriptor bytes as content. Plain
//! projection, grouping, `IS NULL`, `count` and blob-to-blob equality keep
//! descriptors opaque and stay on the cheap path.
use super::InputSchema;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator as Op, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query,
    Select, SelectItem, Statement, TableFactor, UnaryOperator, Visit, Visitor,
};
use std::ops::ControlFlow;
use tl_core::Set;
use tl_graph::{Field, TypeSpec};

pub(super) fn operates_on_blobs<'a>(
    statement: &Statement,
    inputs: impl Iterator<Item = &'a InputSchema>,
) -> bool {
    let mut names = Names::default();
    for input in inputs {
        names.collect(&input.fields);
    }
    let _ = statement.visit(&mut Aliases(&mut names.aliases));
    statement.visit(&mut Operands(&names)).is_break()
}

#[derive(Default)]
struct Names {
    blobs: Set<String>,
    plain: Set<String>,
    // Every name an alias introduces can hide a blob under another name.
    aliases: Set<String>,
}

fn named(f: &Function, name: &str) -> bool {
    f.name.0.last().and_then(|p| p.as_ident()).is_some_and(|id| id.value.eq_ignore_ascii_case(name))
}

fn args(f: &Function) -> impl Iterator<Item = &Expr> {
    let list = match &f.args {
        FunctionArguments::List(list) => list.args.as_slice(),
        _ => &[],
    };
    list.iter().filter_map(|arg| match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
        | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. }
        | FunctionArg::ExprNamed { arg: FunctionArgExpr::Expr(e), .. } => Some(e),
        _ => None,
    })
}

impl Names {
    // `r.b` ends in the name of a record field, so every depth counts.
    fn collect(&mut self, fields: &[Field]) {
        for field in fields {
            let set = if field.ty.contains_blob() { &mut self.blobs } else { &mut self.plain };
            set.insert(field.name.clone());
            let mut ty = &field.ty;
            while let TypeSpec::List(item) | TypeSpec::Nullable(item) = ty {
                ty = item;
            }
            if let TypeSpec::Record(_, fields) = ty {
                self.collect(fields);
            }
        }
    }

    // Unknown names, including aliases and system fields, may be blobs.
    fn maybe_blob(&self, id: &Ident) -> bool {
        self.blobs.contains(&id.value) || self.aliases.contains(&id.value) || !self.plain.contains(&id.value)
    }

    // A value that may be a blob, through selections that keep it opaque.
    fn carries(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Identifier(id) => self.maybe_blob(id),
            Expr::CompoundIdentifier(ids) => ids.last().is_some_and(|id| self.maybe_blob(id)),
            Expr::Nested(inner) => self.carries(inner),
            Expr::Case { conditions, else_result, .. } => {
                conditions.iter().any(|c| self.carries(&c.result))
                    || else_result.as_deref().is_some_and(|e| self.carries(e))
            }
            Expr::Function(f) if named(f, "coalesce") => args(f).any(|e| self.carries(e)),
            _ => false,
        }
    }

    fn mentions(&self, expr: &Expr) -> bool {
        struct Find<'a>(&'a Names);
        impl Visitor for Find<'_> {
            type Break = ();
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                if self.0.carries(expr) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
            }
        }
        expr.visit(&mut Find(self)).is_break()
    }
}

struct Aliases<'a>(&'a mut Set<String>);

impl Visitor for Aliases<'_> {
    type Break = ();
    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        for cte in query.with.iter().flat_map(|w| &w.cte_tables) {
            self.0.extend(cte.alias.columns.iter().map(|c| c.name.value.clone()));
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                self.0.insert(alias.value.clone());
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        let alias = match factor {
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::Function { alias, .. } => alias.as_ref(),
            _ => None,
        };
        self.0.extend(alias.into_iter().flat_map(|a| &a.columns).map(|c| c.name.value.clone()));
        ControlFlow::Continue(())
    }
}

struct Operands<'a>(&'a Names);

impl Visitor for Operands<'_> {
    type Break = ();
    // Each node is checked on its own operands; nested nodes are visited too.
    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let names = self.0;
        let operated = match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Nested(_)
            | Expr::Value(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Exists { .. }
            | Expr::Subquery(_)
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(..) => false,
            Expr::BinaryOp { op: Op::And | Op::Or, .. } | Expr::UnaryOp { op: UnaryOperator::Not, .. } => {
                false
            }
            // `keys.rs` compares two blobs by content; a blob never equals a non-blob.
            Expr::BinaryOp { left, right, op: Op::Eq | Op::NotEq }
            | Expr::IsDistinctFrom(left, right)
            | Expr::IsNotDistinctFrom(left, right) => names.carries(left) != names.carries(right),
            Expr::Case { operand, .. } => operand.as_deref().is_some_and(|e| names.carries(e)),
            Expr::Function(f) if named(f, "count") || named(f, "coalesce") => false,
            Expr::Function(f) => args(f).any(|e| names.carries(e)),
            // Direct operands only: nested operations are visited on their own.
            Expr::BinaryOp { left, right, .. } => names.carries(left) || names.carries(right),
            Expr::UnaryOp { expr, .. } | Expr::Cast { expr, .. } | Expr::InSubquery { expr, .. } => {
                names.carries(expr)
            }
            Expr::InList { expr, list, .. } => names.carries(expr) || list.iter().any(|e| names.carries(e)),
            Expr::Between { expr, low, high, .. } => [expr, low, high].iter().any(|e| names.carries(e)),
            Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
                names.carries(expr) || names.carries(pattern)
            }
            other => names.mentions(other),
        };
        if operated { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    }
}
