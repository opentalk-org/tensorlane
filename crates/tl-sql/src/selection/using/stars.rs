//! `*` over a join with shared keys, as one star for each input.
use super::*;
use ast::{ExcludeSelectItem, ReplaceSelectElement, ReplaceSelectItem, WildcardAdditionalOptions};

/// The columns that the options of a star leave out.
pub(super) fn dropped(options: &WildcardAdditionalOptions) -> impl Iterator<Item = &Ident> {
    let excluded = match &options.opt_exclude {
        Some(ExcludeSelectItem::Single(name)) => std::slice::from_ref(name),
        Some(ExcludeSelectItem::Multiple(names)) => names.as_slice(),
        None => &[],
    };
    let except = options.opt_except.iter();
    let except = except.flat_map(|e| std::iter::once(&e.first_element).chain(&e.additional_elements));
    excluded.iter().filter_map(|name| name.0.last()?.as_ident()).chain(except)
}

/// Each key appears once, where its first input has it.
pub(super) fn expand(from: &Inputs, options: WildcardAdditionalOptions) -> Result<Vec<SelectItem>> {
    if options.opt_ilike.is_some() || options.opt_rename.is_some() || options.opt_alias.is_some() {
        return Err(invalid("SQL: * takes only EXCLUDE, EXCEPT and REPLACE over a join with USING"));
    }
    let leaves = |i: usize, name: &str| {
        from.relations[i].has(name) && from.keys.get(name).is_none_or(|key| key.holders[0] == i)
    };
    let mut without = vec![Vec::new(); from.relations.len()];
    for id in dropped(&options) {
        let mut found = false;
        for (_, names) in without.iter_mut().enumerate().filter(|(i, _)| leaves(*i, &id.value)) {
            names.push(id.value.clone());
            found = true;
        }
        // An unknown name is an error, as in any other star. It may also be a
        // computed column that only the planner can name.
        if !found {
            let computed = from.relations.iter().position(|r| r.columns.contains(&None));
            without[computed.unwrap_or(0)].push(id.value.clone());
        }
    }
    let replaced = options.opt_replace.map_or_else(Vec::new, |replace| replace.items);
    if let Some(item) = replaced.iter().find(|r| !(0..without.len()).any(|i| leaves(i, &r.column_name.value)))
    {
        return Err(invalid(format!("SQL: unknown column {} in REPLACE", item.column_name.value)));
    }
    let mut stars = Vec::with_capacity(without.len());
    for (i, (relation, mut names)) in from.relations.iter().zip(without).enumerate() {
        let mut items: Vec<_> =
            replaced.iter().filter(|r| leaves(i, &r.column_name.value)).cloned().collect();
        for (name, key) in from.keys.iter().filter(|(_, key)| key.holders.contains(&i)) {
            if names.contains(name) {
                continue;
            }
            if key.holders[0] != i {
                names.push(name.clone());
            } else if key.value != relation.column(name)
                && tl_graph::system_type(name).is_none()
                && !items.iter().any(|item| item.column_name.value == *name)
            {
                items.push(Box::new(ReplaceSelectElement {
                    expr: key.value.clone(),
                    column_name: Ident::new(name),
                    as_keyword: true,
                }));
            }
        }
        let exclude = names.into_iter().map(|name| Ident::new(name).into()).collect::<Vec<ObjectName>>();
        stars.push(SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(relation.name.clone()),
            WildcardAdditionalOptions {
                opt_exclude: (!exclude.is_empty()).then_some(ExcludeSelectItem::Multiple(exclude)),
                opt_replace: (!items.is_empty()).then_some(ReplaceSelectItem { items }),
                ..Default::default()
            },
        ));
    }
    Ok(stars)
}
