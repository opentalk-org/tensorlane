//! `JOIN … USING (k)` has one column `k`: the key of the side that kept the
//! row. DataFusion 55 has no such column. It reads one of the inputs without a
//! look at the kind of join, and `*` picks it by the alphabet of the aliases.
//! So every shared key is written out before planning and `USING` becomes `ON`.
use super::{Tables, hidden::dropped, table_name};
use datafusion::sql::sqlparser::ast::{
    self, Expr, Ident, Join, JoinConstraint, JoinOperator, ObjectName, Query, Select, SelectItem, SetExpr,
    Statement, TableAlias, TableFactor, TableWithJoins, Visit, VisitMut, Visitor, VisitorMut,
};
use std::ops::ControlFlow;
use tl_core::{Error, Map, Result, invalid};
mod names;
mod stars;
use names::Names;

/// Rewrite every shared key of `statement`. Any other statement stays as it is.
pub(super) fn merge(statement: &mut Statement, tables: &Tables<'_>) -> Result<()> {
    struct Shared;
    impl Visitor for Shared {
        type Break = ();
        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
            if select.from.iter().any(shares) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        }
    }
    if Visit::visit(&*statement, &mut Shared).is_continue() {
        return Ok(());
    }
    match VisitMut::visit(statement, &mut Merge { names: Names::new(tables), queries: vec![], bound: vec![] })
    {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

macro_rules! constraint {
    ($operator:expr) => {{
        use JoinOperator as J;
        match $operator {
            J::Join(c) | J::Inner(c) | J::Left(c) | J::LeftOuter(c) | J::Right(c) | J::RightOuter(c) => {
                Some(c)
            }
            J::FullOuter(c) | J::CrossJoin(c) | J::Semi(c) | J::LeftSemi(c) | J::RightSemi(c) => Some(c),
            J::Anti(c) | J::LeftAnti(c) | J::RightAnti(c) => Some(c),
            _ => None,
        }
    }};
}

pub(crate) fn constraint(operator: &JoinOperator) -> Option<&JoinConstraint> {
    constraint!(operator)
}

fn constraint_mut(operator: &mut JoinOperator) -> Option<&mut JoinConstraint> {
    constraint!(operator)
}

fn shares(from: &TableWithJoins) -> bool {
    let nested = |factor: &TableFactor| match factor {
        TableFactor::NestedJoin { table_with_joins, .. } => shares(table_with_joins),
        _ => false,
    };
    nested(&from.relation)
        || from.joins.iter().any(|join| {
            let shared = constraint(&join.join_operator)
                .is_some_and(|c| matches!(c, JoinConstraint::Using(_) | JoinConstraint::Natural));
            shared || nested(&join.relation)
        })
}

/// One input of a FROM clause with the columns it shows. None is a computed
/// column without a name of its own.
#[derive(Clone)]
struct Relation {
    name: ObjectName,
    columns: Vec<Option<String>>,
}

impl Relation {
    fn has(&self, column: &str) -> bool {
        self.columns.iter().flatten().any(|name| name == column)
    }

    fn column(&self, name: &str) -> Expr {
        let parts = self.name.0.iter().filter_map(|part| part.as_ident().cloned());
        Expr::CompoundIdentifier(parts.chain([Ident::with_quote('"', name)]).collect())
    }
}

/// A key that several inputs share, and the inputs that hold it.
#[derive(Clone)]
struct Key {
    value: Expr,
    holders: Vec<usize>,
}

#[derive(Clone, Default)]
struct Inputs {
    relations: Vec<Relation>,
    keys: Map<String, Key>,
}

impl Inputs {
    /// The value of an unqualified column, if exactly one is meant.
    fn key(&self, name: &str) -> Result<Key> {
        let mut holders = (0..self.relations.len()).filter(|&i| self.relations[i].has(name));
        if let Some(key) = self.keys.get(name) {
            if holders.all(|i| key.holders.contains(&i)) {
                return Ok(key.clone());
            }
        } else if let Some(i) = holders.next() {
            if holders.next().is_none() {
                return Ok(Key { value: self.relations[i].column(name), holders: vec![i] });
            }
        } else {
            return Err(invalid(format!("SQL: unknown join key {name}")));
        }
        Err(invalid(format!("SQL: ambiguous join key {name}")))
    }

    /// Put the inputs of `other` behind these.
    fn append(&mut self, other: Inputs) {
        let offset = self.relations.len();
        self.relations.extend(other.relations);
        for (name, mut key) in other.keys {
            key.holders.iter_mut().for_each(|i| *i += offset);
            // The same key on both sides of a comma stays ambiguous.
            self.keys.entry(name).or_insert(key);
        }
    }

    fn visible(&self) -> Vec<Option<String>> {
        let mut out = Vec::new();
        for (i, relation) in self.relations.iter().enumerate() {
            let first = |name: &String| self.keys.get(name).is_none_or(|key| key.holders[0] == i);
            out.extend(relation.columns.iter().filter(|c| c.as_ref().is_none_or(first)).cloned());
        }
        out
    }

    fn join(&mut self, right: Inputs, operator: &mut JoinOperator) -> Result<()> {
        use JoinOperator as J;
        let mut merged = Vec::new();
        let full = matches!(operator, J::FullOuter(_));
        let keeps_right = matches!(operator, J::Right(_) | J::RightOuter(_));
        let only_left = matches!(operator, J::Semi(_) | J::LeftSemi(_) | J::Anti(_) | J::LeftAnti(_));
        let only_right = matches!(operator, J::RightSemi(_) | J::RightAnti(_));
        if let Some(constraint) = constraint_mut(operator) {
            let names = match constraint {
                JoinConstraint::Using(names) => names
                    .iter()
                    .map(|name| match name.0.as_slice() {
                        [part] => part.as_ident().map(|id| id.value.clone()),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| invalid("SQL: expected column names in USING"))?,
                JoinConstraint::Natural => {
                    let left = self.visible();
                    let shared = |c: &Option<String>| {
                        c.as_ref().is_some_and(|name| tl_graph::system_type(name).is_none())
                            && left.contains(c)
                    };
                    right.visible().into_iter().filter(shared).flatten().collect()
                }
                _ => vec![],
            };
            let shared = matches!(constraint, JoinConstraint::Using(_) | JoinConstraint::Natural);
            let mut condition = None;
            for name in names {
                let (l, r) = (self.key(&name)?, right.key(&name)?);
                let equal = binary(l.value.clone(), ast::BinaryOperator::Eq, r.value.clone());
                condition = Some(match condition {
                    None => equal,
                    Some(all) => binary(all, ast::BinaryOperator::And, equal),
                });
                merged.push((name, l, r));
            }
            if shared {
                let always = || Expr::Value(ast::Value::Boolean(true).into());
                *constraint = JoinConstraint::On(condition.unwrap_or_else(always));
            }
        }
        if only_right {
            *self = right;
        } else if !only_left {
            let offset = self.relations.len();
            self.append(right);
            for (name, l, r) in merged {
                let holders = l.holders.iter().copied().chain(r.holders.iter().map(|i| i + offset)).collect();
                let value = match (full, keeps_right) {
                    (true, _) => coalesce(l.value, r.value),
                    (_, true) => r.value,
                    _ => l.value,
                };
                self.keys.insert(name, Key { value, holders });
            }
        }
        Ok(())
    }
}

fn binary(left: Expr, op: ast::BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) }
}

fn coalesce(left: Expr, right: Expr) -> Expr {
    let argument = |e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e));
    Expr::Function(ast::Function {
        name: Ident::new("coalesce").into(),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![argument(left), argument(right)],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// A query being rewritten. Its own columns answer ORDER BY first.
#[derive(Default)]
struct Level {
    from: Inputs,
    output: Option<Vec<Option<String>>>,
    /// This is a join condition. It is walked again with the complete query,
    /// where a later join can share its columns, so all of them are settled.
    condition: bool,
}

struct Merge<'a> {
    names: Names<'a>,
    queries: Vec<Level>,
    /// Parameters of the enclosing lambdas.
    bound: Vec<String>,
}

impl Merge<'_> {
    /// Rewrite the joins of one FROM item, innermost and leftmost first.
    fn from(&mut self, item: &mut TableWithJoins) -> Result<Inputs> {
        let mut from = self.factor(&mut item.relation)?;
        for Join { relation, join_operator, .. } in &mut item.joins {
            let right = self.factor(relation)?;
            from.join(right, join_operator)?;
            // A condition sees the inputs up to its own join.
            if let Some(JoinConstraint::On(condition)) = constraint_mut(join_operator) {
                self.queries.push(Level { from: from.clone(), output: None, condition: true });
                let done = VisitMut::visit(condition, self);
                self.queries.pop();
                if let ControlFlow::Break(error) = done {
                    return Err(error);
                }
            }
        }
        Ok(from)
    }

    fn factor(&mut self, factor: &mut TableFactor) -> Result<Inputs> {
        if let TableFactor::NestedJoin { table_with_joins, alias } = factor {
            let from = self.from(table_with_joins)?;
            let Some(alias) = alias else { return Ok(from) };
            let columns = names::renamed(alias, from.visible());
            let relation = Relation { name: alias.name.clone().into(), columns };
            return Ok(Inputs { relations: vec![relation], keys: Map::new() });
        }
        if let TableFactor::Derived { alias: alias @ None, .. } = factor {
            let name = Ident::with_quote('"', self.names.fresh());
            *alias = Some(TableAlias { explicit: true, name, columns: vec![], at: None });
        }
        Ok(Inputs { relations: vec![self.names.relation(factor)?], keys: Map::new() })
    }

    fn value(&self, name: &str) -> Option<Expr> {
        if self.bound.iter().any(|b| b == name) {
            return None;
        }
        for level in self.queries.iter().rev() {
            if let Some(output) = &level.output
                && output.iter().flatten().filter(|column| *column == name).count() == 1
            {
                return None;
            }
            if level.from.keys.contains_key(name) {
                return level.from.key(name).ok().map(|key| key.value);
            }
            if level.from.relations.iter().any(|relation| relation.has(name)) {
                return level.condition.then(|| level.from.key(name).ok()).flatten().map(|key| key.value);
            }
        }
        None
    }

    fn select(&mut self, select: &mut Select) -> Result<()> {
        let mut from = Inputs::default();
        for item in &mut select.from {
            let next = self.from(item)?;
            from.append(next);
        }
        let mut projection = Vec::with_capacity(select.projection.len());
        for item in std::mem::take(&mut select.projection) {
            match item {
                SelectItem::Wildcard(options) if !from.keys.is_empty() => {
                    projection.extend(stars::expand(&from, options)?);
                }
                // The output keeps the name of the key.
                SelectItem::UnnamedExpr(Expr::Identifier(id)) if from.keys.contains_key(&id.value) => {
                    projection
                        .push(SelectItem::ExprWithAlias { expr: Expr::Identifier(id.clone()), alias: id });
                }
                item => projection.push(item),
            }
        }
        select.projection = projection;
        if let Some(level) = self.queries.last_mut() {
            *level = Level { from, ..Level::default() };
        }
        Ok(())
    }
}

fn flow(result: Result<()>) -> ControlFlow<Error> {
    match result {
        Ok(()) => ControlFlow::Continue(()),
        Err(error) => ControlFlow::Break(error),
    }
}

impl VisitorMut for Merge<'_> {
    type Break = Error;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Error> {
        self.queries.push(Level::default());
        flow(self.names.enter(query))
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.queries.pop();
        self.names.exit();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Error> {
        flow(self.select(select))
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Error> {
        let output = self.names.output(select);
        flow(output.map(|output| {
            if let Some(level) = self.queries.last_mut() {
                level.output = Some(output);
            }
        }))
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        match expr {
            Expr::Lambda(lambda) => self.bound.extend(lambda.params.iter().map(|p| p.name.value.clone())),
            Expr::Identifier(id) => {
                if let Some(value) = self.value(&id.value) {
                    *expr = value;
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        if let Expr::Lambda(lambda) = expr {
            self.bound.truncate(self.bound.len() - lambda.params.iter().count());
        }
        ControlFlow::Continue(())
    }
}
