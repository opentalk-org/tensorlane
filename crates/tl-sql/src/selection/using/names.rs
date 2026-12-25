//! The column names of tables, common table expressions and subqueries.
use super::*;

type Columns = Vec<Option<String>>;

pub(super) struct Names<'a> {
    tables: &'a Tables<'a>,
    /// Common table expressions of the enclosing queries, and how many of
    /// each query are complete. An earlier one never sees a later one.
    with: Vec<(Vec<(String, Columns)>, usize)>,
    next: usize,
}

impl<'a> Names<'a> {
    pub fn new(tables: &'a Tables<'a>) -> Self {
        Self { tables, with: vec![], next: 0 }
    }

    pub fn fresh(&mut self) -> String {
        self.next += 1;
        format!("__joined{}", self.next)
    }

    /// The visitor walks the definitions of a query first, in their order.
    pub fn enter(&mut self, query: &Query) -> Result<()> {
        self.with.push((vec![], 0));
        for table in query.with.iter().flat_map(|with| &with.cte_tables) {
            let columns = renamed(&table.alias, self.query(&table.query)?);
            let (tables, ready) = self.with.last_mut().expect("a query was entered");
            tables.push((table.alias.name.value.clone(), columns));
            *ready += 1;
        }
        if let Some((_, ready)) = self.with.last_mut() {
            *ready = 0;
        }
        Ok(())
    }

    pub fn exit(&mut self) {
        self.with.pop();
        if let Some((tables, ready)) = self.with.last_mut()
            && *ready < tables.len()
        {
            *ready += 1;
        }
    }

    fn query(&mut self, query: &Query) -> Result<Columns> {
        self.enter(query)?;
        if let Some((tables, ready)) = self.with.last_mut() {
            *ready = tables.len();
        }
        let columns = self.body(&query.body);
        self.with.pop();
        columns
    }

    fn body(&mut self, body: &SetExpr) -> Result<Columns> {
        Ok(match body {
            SetExpr::Select(select) => self.output(select)?,
            SetExpr::Query(query) => self.query(query)?,
            SetExpr::SetOperation { left, .. } => self.body(left)?,
            SetExpr::Values(values) => {
                let width = values.rows.first().map_or(0, |row| row.len());
                (1..=width).map(|i| Some(format!("column{i}"))).collect()
            }
            _ => vec![],
        })
    }

    /// The names that a SELECT gives its columns.
    pub fn output(&mut self, select: &Select) -> Result<Columns> {
        let mut from = None;
        let mut out = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::ExprWithAlias { alias, .. } => out.push(Some(alias.value.clone())),
                SelectItem::UnnamedExpr(Expr::Identifier(id)) => out.push(Some(id.value.clone())),
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ids)) => {
                    out.push(ids.last().map(|id| id.value.clone()));
                }
                SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                    let from = match &mut from {
                        Some(from) => from,
                        none => none.insert(self.inputs(&select.from)?),
                    };
                    let columns = match item {
                        SelectItem::QualifiedWildcard(
                            ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                            _,
                        ) => from
                            .relations
                            .iter()
                            .filter(|r| named(r, name))
                            .flat_map(|r| r.columns.clone())
                            .collect(),
                        _ => from.visible(),
                    };
                    let hidden = |name: &String| {
                        tl_graph::system_type(name).is_some()
                            || stars::dropped(options).any(|id| id.value == *name)
                    };
                    out.extend(columns.into_iter().filter(|c| !c.as_ref().is_some_and(hidden)));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    fn inputs(&mut self, items: &[TableWithJoins]) -> Result<Inputs> {
        let mut all = Inputs::default();
        for item in items {
            let mut from = self.input(&item.relation)?;
            for join in &item.joins {
                let right = self.input(&join.relation)?;
                from.join(right, &mut join.join_operator.clone())?;
            }
            all.append(from);
        }
        Ok(all)
    }

    fn input(&mut self, factor: &TableFactor) -> Result<Inputs> {
        if let TableFactor::NestedJoin { table_with_joins, alias: None } = factor {
            return self.inputs(std::slice::from_ref(table_with_joins));
        }
        Ok(Inputs { relations: vec![self.relation(factor)?], keys: Map::new() })
    }

    pub fn relation(&mut self, factor: &TableFactor) -> Result<Relation> {
        let (name, alias, columns) = match factor {
            TableFactor::Table { name, alias, args: None, .. } => (name.clone(), alias, self.table(name)?),
            // The only table functions are `generate_series` and `range`.
            TableFactor::Table { name, alias, .. } => (name.clone(), alias, vec![Some("value".into())]),
            TableFactor::Derived { subquery, alias, .. } => {
                (Ident::new("").into(), alias, self.query(subquery)?)
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let from = self.inputs(std::slice::from_ref(table_with_joins))?;
                (Ident::new("").into(), alias, from.visible())
            }
            _ => return Err(invalid("expected a bound SQL table or subquery")),
        };
        Ok(match alias {
            Some(alias) => Relation { name: alias.name.clone().into(), columns: renamed(alias, columns) },
            None => Relation { name, columns },
        })
    }

    fn table(&self, name: &ObjectName) -> Result<Columns> {
        let key = table_name(name).ok_or_else(|| invalid("expected table or qualified table"))?;
        if key.schema().is_none() {
            for (tables, ready) in self.with.iter().rev() {
                if let Some((_, columns)) = tables[..*ready].iter().find(|(name, _)| name == key.table()) {
                    return Ok(columns.clone());
                }
            }
        }
        let table =
            self.tables.resolve(&key)?.ok_or_else(|| invalid(format!("SQL: unknown SQL input {key}")))?;
        Ok(table.schema().fields().iter().map(|field| Some(field.name().clone())).collect())
    }
}

/// Whether a qualified star means `relation`. A bare name also finds a table
/// of a bound version.
fn named(relation: &Relation, name: &ObjectName) -> bool {
    let parts = |name: &ObjectName| -> Vec<String> {
        name.0.iter().filter_map(|part| part.as_ident()).map(|id| id.value.clone()).collect()
    };
    parts(&relation.name).ends_with(&parts(name))
}

/// The names behind an alias. Its own list of columns skips the hidden ones.
pub(super) fn renamed(alias: &TableAlias, mut columns: Columns) -> Columns {
    let shown = columns.iter_mut().filter(|c| c.as_ref().is_none_or(|n| tl_graph::system_type(n).is_none()));
    for (column, name) in shown.zip(&alias.columns) {
        *column = Some(name.name.value.clone());
    }
    columns
}
