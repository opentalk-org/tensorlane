use super::{
    Analysis, Expr, Field, GroupByExpr, Ident, JoinConstraint, JoinOperator, Map, NamedWindowDefinition,
    NamedWindowExpr, ObjectName, ObjectNamePart, Query, Result, Select, SelectItem,
    SelectItemQualifiedWildcardKind, Set, SetExpr, Source, TableAlias, TableFactor, TableWithJoins,
    canonical::pointwise, invalid,
};
use tl_graph::system_type as metadata;

pub(super) struct Table {
    pub(super) alias: String,
    pub(super) fields: Vec<String>,
    source: Option<usize>,
}
#[derive(Default)]
pub(super) struct Scope {
    pub(super) grouped: bool,
    pub(super) relations: Vec<Table>,
    aliases: Map<String, usize>,
    pub(super) sorting: bool,
    /// Whether a join can fill the key from its right side. The key is then
    /// a column of neither side.
    pub(super) using: Map<String, bool>,
    windows: Set<String>,
}

fn rename_columns(alias: &mut TableAlias, fields: &mut [String]) -> Result<()> {
    if !alias.columns.is_empty() && alias.columns.len() != fields.len() {
        return Err(invalid(format!("wrong column count for SQL alias {}", alias.name)));
    }
    for (i, (a, f)) in alias.columns.iter_mut().zip(fields).enumerate() {
        *f = a.name.value.clone();
        a.name = Ident::new(format!("c{i}"));
    }
    Ok(())
}
pub(super) fn ident(name: &ObjectName) -> Result<&str> {
    if let [ObjectNamePart::Identifier(i)] = name.0.as_slice() {
        Ok(&i.value)
    } else {
        Err(invalid(format!("unknown SQL table or column {name}")))
    }
}

impl Analysis<'_> {
    fn relation(&mut self, r: &mut TableFactor, scope: &mut Scope, items: &[SelectItem]) -> Result<()> {
        let (table, alias, mut fields, source) = match r {
            TableFactor::Table { name, alias, args: None, version: None, .. } => {
                let key = ident(name)?.to_owned();
                if let Some((id, fields)) = self.ctes.get(&key) {
                    *name = Ident::new(id).into();
                    (key, alias, fields.clone(), None)
                } else {
                    let i = key
                        .strip_prefix("$in")
                        .and_then(|v| v.parse::<usize>().ok())
                        .filter(|&i| i < self.sources.len())
                        .ok_or_else(|| invalid(format!("undefined SQL table {key}")))?;
                    let names = self.sources[i].table.schema.iter().map(|f| f.name.clone()).collect();
                    (key, alias, names, Some(i))
                }
            }
            TableFactor::Derived { lateral: false, alias, subquery, .. } => {
                self.complex = true;
                (String::new(), alias, self.bind_query(subquery)?, None)
            }
            _ => return Err(invalid("use a 1-to-N generator instead of LATERAL, UNNEST or table functions")),
        };
        let alias_name = format!("r{}", scope.relations.len());
        let alias = if let Some(alias) = alias {
            rename_columns(alias, &mut fields)?;
            if source.is_some() && !alias.columns.is_empty() {
                // Source slots already encode the selected ordinals. Canonicalize
                // like the equivalent named query, away from legacy positional IDs.
                self.positional = true;
                alias.columns.clear();
            }
            alias.explicit = true;
            std::mem::replace(&mut alias.name, Ident::new(alias_name)).value
        } else {
            *alias = Some(TableAlias {
                explicit: true,
                name: Ident::new(alias_name),
                columns: Vec::new(),
                at: None,
            });
            table
        };
        if scope.relations.iter().any(|r| r.alias == alias) {
            return Err(invalid(format!("duplicate SQL table alias {alias}")));
        }
        // A star consumes the complete row in schema order, regardless of
        // earlier references in projections or JOIN USING clauses.
        if let Some(i) = source
            && items.iter().any(|item| match item {
                SelectItem::Wildcard(_) => true,
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(t), _) => {
                    ident(t).is_ok_and(|q| q == alias)
                }
                _ => false,
            })
        {
            let input = &mut self.sources[i];
            input.columns = input.table.schema.iter().map(|f| f.name.clone()).collect();
        }
        scope.relations.push(Table { alias, fields, source });
        Ok(())
    }

    fn bind_sources(&mut self, from: &mut [TableWithJoins], items: &[SelectItem]) -> Result<Scope> {
        let (mut scope, mut outer, mut merged) = (Scope::default(), false, false);
        for r in from {
            self.relation(&mut r.relation, &mut scope, items)?;
            for join in &mut r.joins {
                self.complex = true;
                self.relation(&mut join.relation, &mut scope, items)?;
                use JoinOperator::{CrossJoin, FullOuter, Inner, LeftOuter, RightOuter};
                let joined = std::mem::replace(&mut join.join_operator, CrossJoin(JoinConstraint::None));
                join.join_operator = self.normalized(joined)?;
                outer |= matches!(join.join_operator, LeftOuter(_) | RightOuter(_) | FullOuter(_));
                merged |= matches!(join.join_operator, RightOuter(_) | FullOuter(_));
                let constraint = match &mut join.join_operator {
                    Inner(c) | LeftOuter(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) => c,
                    _ => unreachable!(),
                };
                match constraint {
                    JoinConstraint::Natural => return Err(invalid("SQL view joins require explicit keys")),
                    JoinConstraint::Using(keys) => {
                        let n = scope.relations.len();
                        for key in keys {
                            let name = ident(key)?.to_owned();
                            let left = (0..n - 1)
                                .find(|&i| scope.relations[i].fields.contains(&name))
                                .ok_or_else(|| invalid(format!("unknown SQL join key {name}")))?;
                            // Results kept from when an outer join gave the key
                            // of a fixed side must not answer for it.
                            let mut tag = String::from(if merged {
                                "m"
                            } else if outer {
                                "k"
                            } else {
                                ""
                            });
                            for i in [left, n - 1] {
                                let t = &scope.relations[i];
                                let k = t
                                    .fields
                                    .iter()
                                    .position(|f| f == &name)
                                    .ok_or_else(|| invalid(format!("unknown SQL join key {name}")))?;
                                let canonical = self.mark(t, k)?;
                                tag.push_str(&format!("r{i}_{canonical}"));
                            }
                            *key = Ident::new(tag).into();
                            *scope.using.entry(name).or_default() |= merged;
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(scope)
    }

    fn mark(&mut self, t: &Table, field: usize) -> Result<String> {
        let Some(i) = t.source else { return Ok(format!("c{field}")) };
        self.sources[i].mark(field)
    }

    pub(super) fn column(&mut self, qualifier: Option<&str>, name: &str) -> Result<String> {
        for (depth, scope) in self.scopes.iter().rev().enumerate() {
            // ORDER BY sees the projected row first. Qualified references and
            // correlated subqueries still refer to the underlying relations.
            if depth == 0
                && scope.sorting
                && qualifier.is_none()
                && let Some(i) = scope.aliases.get(name)
            {
                return Ok(format!("a{i}"));
            }
            let (mut found, mut qualified) = (None, false);
            for (r, t) in scope.relations.iter().enumerate() {
                if qualifier.is_some_and(|q| q != t.alias) {
                    continue;
                }
                qualified = qualifier.is_some();
                let col = if let Some(i) = t.fields.iter().position(|f| f == name) {
                    match t.source {
                        Some(s) => self.sources[s].mark(i)?,
                        None => format!("c{i}"),
                    }
                } else if let (Some(s), Some(ty)) = (t.source, metadata(name)) {
                    let system = &mut self.sources[s].system;
                    if !system.iter().any(|f| f.name == name) {
                        system.push(Field::new(name, ty));
                    }
                    name.to_owned()
                } else {
                    continue;
                };
                if found.is_some() {
                    if scope.using.contains_key(name) {
                        continue;
                    }
                    return Err(invalid(format!("ambiguous SQL column {name}")));
                }
                let own = qualifier.is_some() || !scope.using.get(name).is_some_and(|merged| *merged);
                found = Some(format!("{}d{depth}r{r}_{col}", if own { "" } else { "m" }));
            }
            if let Some(match_) = found {
                return Ok(match_);
            }
            if qualified {
                break;
            }
        }
        // A column of an enclosing query goes before the query's own aliases.
        if qualifier.is_none()
            && let Some(i) = self.scopes.iter().rev().find_map(|scope| scope.aliases.get(name))
        {
            return Ok(format!("a{i}"));
        }
        Err(invalid(format!("unknown SQL column {name}")))
    }

    fn expand(&mut self, qualifier: Option<&str>, out: &mut Vec<String>) -> Result<usize> {
        let scope = self.scopes.last().unwrap();
        let mut matched = None;
        for (r, t) in scope.relations.iter().enumerate() {
            if qualifier.is_some_and(|q| q != t.alias) {
                continue;
            }
            matched = Some(r);
            for (i, name) in t.fields.iter().enumerate() {
                if metadata(name).is_some() {
                    continue;
                }
                if let Some(s) = t.source {
                    self.sources[s].mark(i)?;
                }
                if qualifier.is_some() || !scope.using.contains_key(name) || !out.contains(name) {
                    out.push(name.clone());
                }
            }
        }
        matched.ok_or_else(|| invalid("unknown SQL wildcard source"))
    }

    fn project(&mut self, items: &mut [SelectItem]) -> Result<Vec<String>> {
        let mut fields = Vec::new();
        let mut aliases = Map::new();
        for item in items {
            use SelectItem::{ExprWithAlias, QualifiedWildcard, UnnamedExpr, Wildcard};
            let (expr, name) = match item {
                Wildcard(_) => {
                    self.expand(None, &mut fields)?;
                    continue;
                }
                QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(t), _) => {
                    let r = self.expand(Some(ident(t)?), &mut fields)?;
                    *t = Ident::new(format!("r{r}")).into();
                    continue;
                }
                UnnamedExpr(expr) => {
                    let name = match expr {
                        Expr::Identifier(i) => i.value.clone(),
                        Expr::CompoundIdentifier(ids) => ids.last().unwrap().value.clone(),
                        _ => expr.to_string(),
                    };
                    (expr, name)
                }
                ExprWithAlias { expr, alias } => {
                    let name = alias.value.clone();
                    let expr = std::mem::replace(expr, Expr::Value(sqlparser::ast::Value::Null.into()));
                    *item = UnnamedExpr(expr);
                    let UnnamedExpr(expr) = item else { unreachable!() };
                    (expr, name)
                }
                _ => return Err(invalid("unsupported SQL projection")),
            };
            self.rewrite(expr)?;
            // Both qualified and bare columns are now canonical identifiers.
            self.computed |= !matches!(expr, Expr::Identifier(_));
            self.complex |= !pointwise(expr);
            aliases.insert(name.clone(), fields.len());
            fields.push(name);
        }
        self.scopes.last_mut().unwrap().aliases = aliases;
        Ok(fields)
    }

    pub(super) fn partitioned(&self, name: &str) -> bool {
        self.scopes.last().is_some_and(|s| s.windows.contains(name))
    }

    /// Resolve dependencies and return projected names for enclosing queries.
    /// The SQL validator types the complete view once.
    pub(super) fn bind_query(&mut self, q: &mut Query) -> Result<Vec<String>> {
        let inherited = self.ctes.clone();
        if let Some(with) = &mut q.with {
            self.complex = true;
            if with.recursive {
                return Err(invalid("use a feedback loop instead of a RECURSIVE CTE"));
            }
            let mut local = Set::new();
            for cte in &mut with.cte_tables {
                let mut fields = self.bind_query(&mut cte.query)?;
                rename_columns(&mut cte.alias, &mut fields)?;
                let id = format!("t{}", self.ctes.len());
                let name = std::mem::replace(&mut cte.alias.name, Ident::new(&id)).value;
                if !local.insert(name.clone()) {
                    return Err(invalid(format!("duplicate SQL CTE {name}")));
                }
                self.ctes.insert(name, (id, fields));
            }
        }
        if !q.locks.is_empty() || !q.pipe_operators.is_empty() {
            return Err(invalid("SQL views are read-only and prohibit LATERAL"));
        }
        let limited = q.limit_clause.is_some() || q.fetch.is_some();
        self.global |= q.order_by.is_some() && limited;
        self.complex |= limited || q.order_by.is_some();
        let fields = match q.body.as_mut() {
            SetExpr::Select(select) => self.bind_select(select)?,
            SetExpr::Values(values) => {
                self.scopes.push(Scope::default());
                self.rewrite(values)?;
                // DataFusion names the projected fields column1, column2, …
                // until a CTE or table alias names them in its outer scope.
                let width = values.rows.first().map_or(0, |row| row.len());
                let fields: Vec<_> = (1..=width).map(|i| format!("column{i}")).collect();
                self.scopes.last_mut().unwrap().aliases =
                    fields.iter().enumerate().map(|(i, f)| (f.clone(), i)).collect();
                fields
            }
            _ => {
                return Err(invalid(
                    "SQL views require read-only SELECT. Use table spreads for UNION or UNION ALL",
                ));
            }
        };
        self.rewrite(&mut q.limit_clause)?;
        self.rewrite(&mut q.fetch)?;
        if let Some(order) = &mut q.order_by {
            self.scopes.last_mut().unwrap().sorting = true;
            self.rewrite(order)?;
        }
        self.scopes.pop();
        self.ctes = inherited;
        Ok(fields)
    }

    fn bind_select(&mut self, select: &mut Select) -> Result<Vec<String>> {
        if select.into.is_some() || !select.lateral_views.is_empty() {
            return Err(invalid("SQL views are read-only and prohibit LATERAL"));
        }
        self.global |= select.from.len() > 1;
        self.complex |= select.distinct.is_some()
            || !matches!(&select.group_by, GroupByExpr::Expressions(e,_) if e.is_empty());
        let mut from = std::mem::take(&mut select.from);
        let mut scope = self.bind_sources(&mut from, &select.projection)?;
        scope.grouped = matches!(&select.group_by, GroupByExpr::Expressions(e, _) if !e.is_empty());
        for NamedWindowDefinition(id, w) in &select.named_window {
            let known = |base: &Ident| scope.windows.contains(&base.value);
            let partitioned = match w {
                NamedWindowExpr::NamedWindow(base) => known(base),
                NamedWindowExpr::WindowSpec(w) => {
                    !w.partition_by.is_empty() || w.window_name.as_ref().is_some_and(known)
                }
            };
            if partitioned {
                scope.windows.insert(id.value.clone());
            }
        }
        self.scopes.push(scope);
        let mut projection = self.list_columns(std::mem::take(&mut select.projection))?;
        let fields = self.project(&mut projection)?;
        for r in &mut from {
            for join in &mut r.joins {
                self.rewrite(&mut join.join_operator)?;
            }
        }
        self.rewrite_select(select)?;
        select.from = from;
        select.projection = projection;
        Ok(fields)
    }
}

impl Source<'_> {
    fn mark(&mut self, field: usize) -> Result<String> {
        let name = &self.table.schema[field].name;
        if self.check_temp && self.table.temp.contains(name) {
            return Err(invalid(format!("temp column {name} in SQL")));
        }
        if !self.columns.contains(name) {
            self.columns.push(name.clone());
        }
        Ok(format!("s{}f{field}", self.index))
    }
}
