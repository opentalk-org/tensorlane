use super::{
    Analysis, ControlFlow, Distinct, Error, Expr, Ident, ObjectNamePart, Query, Result, Select, VisitMut,
    VisitorMut, WindowType, invalid,
};

struct Rewrite<'a, 'b> {
    analysis: &'a mut Analysis<'b>,
    nested: usize,
}
impl VisitorMut for Rewrite<'_, '_> {
    type Break = Error;
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if self.nested == 0 {
            self.analysis.complex = true;
            if let Err(e) = self.analysis.bind_query(q) {
                return ControlFlow::Break(e);
            }
        }
        self.nested += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.nested -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Error> {
        if self.nested != 0 {
            return ControlFlow::Continue(());
        }
        let column = match e {
            Expr::Identifier(i) => Some(self.analysis.column(None, &i.value)),
            Expr::CompoundIdentifier(ids) => match ids.as_slice() {
                [a, c] => Some(self.analysis.column(Some(&a.value), &c.value)),
                _ => return ControlFlow::Break(invalid(format!("invalid SQL column {e}"))),
            },
            Expr::Function(f) => {
                let name = match f.name.0.as_slice() {
                    [ObjectNamePart::Identifier(id)] => id.value.as_str(),
                    _ => "",
                };
                if name.eq_ignore_ascii_case("unnest") || name.eq_ignore_ascii_case("unnest_outer") {
                    return ControlFlow::Break(invalid("use a 1-to-N generator instead of UNNEST"));
                }
                self.analysis.complex |=
                    f.over.is_some() || f.filter.is_some() || super::canonical::is_complex_function(name);
                self.analysis.volatile |= super::SqlSpec::observes_runtime(name);
                self.analysis.global |= (name.eq_ignore_ascii_case("median")
                    && !self.analysis.scopes.last().is_some_and(|scope| scope.grouped))
                    || match &f.over {
                        Some(WindowType::WindowSpec(w)) => {
                            w.partition_by.is_empty()
                                && !w
                                    .window_name
                                    .as_ref()
                                    .is_some_and(|id| self.analysis.partitioned(&id.value))
                        }
                        Some(WindowType::NamedWindow(id)) => !self.analysis.partitioned(&id.value),
                        None => false,
                    };
                for part in &mut f.name.0 {
                    if let ObjectNamePart::Identifier(id) = part
                        && id.quote_style.is_none()
                    {
                        id.value.make_ascii_lowercase();
                    }
                }
                None
            }
            _ => None,
        };
        if let Some(column) = column {
            let new = match column {
                Ok(c) => c,
                Err(e) => return ControlFlow::Break(e),
            };
            *e = Expr::Identifier(Ident::new(new));
        }
        ControlFlow::Continue(())
    }
}

impl Analysis<'_> {
    pub(super) fn rewrite(&mut self, e: &mut impl VisitMut) -> Result<()> {
        let mut visitor = Rewrite { analysis: self, nested: 0 };
        match e.visit(&mut visitor) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(err) => Err(err),
        }
    }

    pub(super) fn rewrite_select(&mut self, select: &mut Select) -> Result<()> {
        // `DISTINCT ON` sees the projected row first, like ORDER BY.
        let mut distinct = select.distinct.take();
        if let Some(Distinct::On(keys)) = &mut distinct {
            self.scopes.last_mut().unwrap().sorting = true;
            self.rewrite(keys)?;
            self.scopes.last_mut().unwrap().sorting = false;
        }
        self.rewrite(select)?;
        select.distinct = distinct;
        Ok(())
    }
}

use super::{Map, Parser, ParserOptions, Schema, TableFactor, sql_error};
use sqlparser::dialect::GenericDialect;

// The validator binds the full schema. The worker receives only referenced
// columns, in slot order. Apply the same projection to the source alias list.
pub(super) fn project_aliases(
    query: &str,
    schemas: &Map<String, Schema>,
    slots: &[Vec<String>],
) -> Result<String> {
    // Keep strings and names as they are spelled. Only that spelling prints exactly.
    let mut statement = Parser::new(&GenericDialect)
        .with_options(ParserOptions::new().with_unescape(false))
        .try_with_sql(query)
        .and_then(|mut parser| parser.parse_statement())
        .map_err(sql_error)?;
    tl_syntax::regroup_sql(&mut statement);
    if let ControlFlow::Break(error) = statement.visit(&mut Aliases { schemas, slots }) {
        return Err(error);
    }
    Ok(statement.to_string())
}

struct Aliases<'a> {
    schemas: &'a Map<String, Schema>,
    slots: &'a [Vec<String>],
}

impl VisitorMut for Aliases<'_> {
    type Break = Error;
    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
        if let TableFactor::Table { name, alias: Some(alias), .. } = factor
            && !alias.columns.is_empty()
            && let Some(id) = name.0.first().and_then(ObjectNamePart::as_ident)
            && let Some(schema) = self.schemas.get(&id.value)
            && let Some(i) = id.value.strip_prefix("$in").and_then(|n| n.parse::<usize>().ok())
        {
            let names = std::mem::take(&mut alias.columns);
            for field in &self.slots[i] {
                let Some(column) = schema.iter().position(|f| f.name == *field).and_then(|j| names.get(j))
                else {
                    return ControlFlow::Break(super::invalid("missing projected SQL alias"));
                };
                alias.columns.push(column.clone());
            }
        }
        ControlFlow::Continue(())
    }
}
