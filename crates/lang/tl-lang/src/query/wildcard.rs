//! `* EXCLUDE (x)` and `* REPLACE (e AS x)` name columns of their input. The
//! identity must follow the column, not its spelling, so such a wildcard is
//! analysed as the list of columns it stands for.
use super::{Analysis, Expr, Ident, Result, SelectItem, SelectItemQualifiedWildcardKind, Set, invalid};
use sqlparser::ast::{ExcludeSelectItem, WildcardAdditionalOptions};
use tl_graph::system_type as metadata;

impl Analysis<'_> {
    /// Replaces every wildcard with options by its columns. A plain wildcard
    /// keeps its shape.
    pub(super) fn list_columns(&self, items: Vec<SelectItem>) -> Result<Vec<SelectItem>> {
        let mut listed = Vec::with_capacity(items.len());
        for item in items {
            let (table, options) = match &item {
                SelectItem::Wildcard(options) => (None, options),
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(t), options) => {
                    (Some(super::scope::ident(t)?), options)
                }
                _ => {
                    listed.push(item);
                    continue;
                }
            };
            let plain = WildcardAdditionalOptions {
                wildcard_token: options.wildcard_token.clone(),
                ..Default::default()
            };
            if *options == plain {
                listed.push(item);
            } else {
                self.columns(table, options, &mut listed)?;
            }
        }
        Ok(listed)
    }

    fn columns(
        &self,
        table: Option<&str>,
        options: &WildcardAdditionalOptions,
        out: &mut Vec<SelectItem>,
    ) -> Result<()> {
        if options.opt_ilike.is_some() || options.opt_rename.is_some() || options.opt_alias.is_some() {
            return Err(invalid("unsupported SQL projection"));
        }
        let mut dropped = Set::new();
        match &options.opt_exclude {
            Some(ExcludeSelectItem::Single(name)) => {
                dropped.insert(super::scope::ident(name)?);
            }
            Some(ExcludeSelectItem::Multiple(names)) => {
                for name in names {
                    dropped.insert(super::scope::ident(name)?);
                }
            }
            None => (),
        }
        if let Some(except) = &options.opt_except {
            dropped.extend(
                std::iter::once(&except.first_element)
                    .chain(&except.additional_elements)
                    .map(|i| i.value.as_str()),
            );
        }
        let replaced = options.opt_replace.iter().flat_map(|r| &r.items).collect::<Vec<_>>();
        let scope = self.scopes.last().unwrap();
        let mut joined = Set::new();
        for relation in scope.relations.iter().filter(|r| table.is_none_or(|t| t == r.alias)) {
            for name in relation.fields.iter().filter(|name| metadata(name).is_none()) {
                // `USING` yields one column for both sides.
                let shared = table.is_none() && scope.using.contains_key(name);
                if dropped.contains(name.as_str()) || shared && !joined.insert(name) {
                    continue;
                }
                if let Some(element) = replaced.iter().find(|e| &e.column_name.value == name) {
                    out.push(SelectItem::ExprWithAlias {
                        expr: element.expr.clone(),
                        alias: element.column_name.clone(),
                    });
                    continue;
                }
                let column = Ident::with_quote('"', name);
                out.push(SelectItem::UnnamedExpr(if shared || relation.alias.is_empty() {
                    Expr::Identifier(column)
                } else {
                    Expr::CompoundIdentifier(vec![Ident::with_quote('"', &relation.alias), column])
                }));
            }
        }
        Ok(())
    }
}
