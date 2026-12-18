//! An explicitly referenced system column is present in the input schema.
//! Keep it invisible to stars in the executable query as well as the binder.
use super::{
    ControlFlow, GenericDialect, Ident, Map, ObjectNamePart, Parser, Result, Schema, Select, SelectItem,
    SelectItemQualifiedWildcardKind, Set, TableFactor, VisitMut, VisitorMut, syntax,
};
use sqlparser::ast::ExcludeSelectItem;
use tl_core::Error;

struct Metadata<'a>(&'a Map<String, Schema>);

impl VisitorMut for Metadata<'_> {
    type Break = Error;
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Error> {
        let mut hidden = Map::new();
        for table in &select.from {
            for factor in std::iter::once(&table.relation).chain(table.joins.iter().map(|j| &j.relation)) {
                if let TableFactor::Table { name, alias, .. } = factor
                    && let Some(id) = name.0.first().and_then(ObjectNamePart::as_ident)
                    && let Some(fields) = self.0.get(&id.value)
                {
                    let alias = alias.as_ref().map(|a| &a.name).unwrap_or(id);
                    hidden.insert(&alias.value, fields);
                }
            }
        }
        for item in &mut select.projection {
            let (qualifier, options) = match item {
                SelectItem::Wildcard(o) => (None, o),
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(t), o) => {
                    (t.0.first().and_then(ObjectNamePart::as_ident).map(|id| &id.value), o)
                }
                _ => continue,
            };
            let mut names = Set::new();
            for (table, fields) in &hidden {
                if qualifier.is_none_or(|q| q == *table) {
                    names.extend(fields.iter().filter(|f| f.name.starts_with('_')).map(|f| f.name.as_str()));
                }
            }
            if !names.is_empty() {
                if let Some(except) = &mut options.opt_except {
                    for name in names {
                        if except.first_element.value != name
                            && !except.additional_elements.iter().any(|id| id.value == name)
                        {
                            except.additional_elements.push(Ident::new(name));
                        }
                    }
                    continue;
                }
                let mut excluded = match options.opt_exclude.take() {
                    Some(ExcludeSelectItem::Multiple(names)) => names,
                    Some(ExcludeSelectItem::Single(name)) => vec![name],
                    None => vec![],
                };
                for name in names {
                    let field = Ident::new(name).into();
                    if !excluded.contains(&field) {
                        excluded.push(field)
                    }
                }
                options.opt_exclude = Some(ExcludeSelectItem::Multiple(excluded));
            }
        }
        ControlFlow::Continue(())
    }
}

pub(super) fn hide(query: &str, inputs: &Map<String, Schema>) -> Result<String> {
    let mut statement = Parser::parse_sql(&GenericDialect, query).map_err(syntax)?.remove(0);
    if let ControlFlow::Break(error) = statement.visit(&mut Metadata(inputs)) {
        return Err(error);
    }
    Ok(statement.to_string())
}
