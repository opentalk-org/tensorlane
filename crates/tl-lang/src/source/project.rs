use crate::{Expr, Field, Map, PortRef, Result, Set, invalid};

// Every writer traverses the same optional markers in the shared suffix.
// Track each occurrence separately so a later pick cannot revive a hidden name.
#[derive(Default)]
pub(crate) struct OptionalFields<'a> {
    pub(crate) include_temp: bool,
    pub(crate) names: Set<&'a str>,
    pub(crate) missing: Vec<Option<&'a str>>,
}

impl<'a> OptionalFields<'a> {
    fn observe(&mut self, index: usize, name: &'a str, present: bool) {
        if index == self.missing.len() {
            self.missing.push((!present).then_some(name));
        } else if present {
            self.missing[index] = None;
        }
    }
}

pub(crate) struct Projected {
    pub(crate) table: PortRef,
    pub(crate) origins: Vec<(String, String)>,
}

// A projection only changes the public view of the existing producers.
// Keep each InputRef, including its original port and physical column.
pub(crate) fn project<'a>(
    table: &PortRef,
    selectors: impl IntoIterator<Item = &'a Expr>,
    marked: &mut OptionalFields<'a>,
) -> Result<PortRef> {
    project_tracked(table, selectors, marked).map(|p| p.table)
}

pub(crate) fn project_tracked<'a>(
    table: &PortRef,
    selectors: impl IntoIterator<Item = &'a Expr>,
    marked: &mut OptionalFields<'a>,
) -> Result<Projected> {
    let mut selectors = selectors.into_iter().peekable();
    if selectors.peek().is_none() {
        let origins = table.schema.iter().map(|f| (f.name.clone(), f.name.clone())).collect();
        return Ok(Projected { table: table.clone(), origins });
    }
    // Track each surviving field with its original key in `table` and any
    // optional marker carried across renames, then remap metadata maps once.
    let mut fields: Vec<(&str, Field, Option<&'a str>)> =
        table.schema.iter().map(|f| (f.name.as_str(), f.clone(), None)).collect();
    let missing = |name: &str| invalid(format!("unknown projection column {name}"));
    let mut marker = 0;
    for selector in selectors {
        let Expr::Project { fields: items, omit, .. } = selector else { unreachable!() };
        if *omit {
            let mut hidden: Set<_> = items.iter().map(|f| f.source.as_str()).collect();
            fields.retain(|(_, f, _)| !hidden.remove(f.name.as_str()));
            if let Some(name) = hidden.first() {
                return Err(missing(name));
            }
        } else {
            let mut chosen: Map<_, _> = items.iter().map(|f| (f.source.as_str(), None)).collect();
            for entry in fields.drain(..) {
                if let Some(slot) = chosen.get_mut(entry.1.name.as_str()) {
                    *slot = Some(entry);
                }
            }
            for item in items {
                let entry = chosen.remove(item.source.as_str()).flatten();
                if item.optional {
                    let supplied = entry
                        .as_ref()
                        .is_some_and(|(orig, _, _)| marked.include_temp || !table.temp.contains(*orig));
                    marked.observe(marker, &item.source, supplied);
                    marker += 1;
                } else if entry.is_none() {
                    return Err(missing(&item.source));
                }
                if let Some((orig, mut field, mut opt)) = entry {
                    if item.optional || opt.is_some() {
                        opt = Some(item.output());
                    }
                    if let Some(alias) = &item.alias {
                        field.name.clone_from(alias);
                    }
                    fields.push((orig, field, opt));
                }
            }
        }
        if fields.is_empty() && marker == 0 {
            return Err(invalid("projection must retain at least one column"));
        }
    }
    let mut schema = Vec::with_capacity(fields.len());
    let mut origins = Vec::with_capacity(fields.len());
    let mut columns = Map::new();
    let mut temp = Set::new();
    let mut column_origins = Map::new();
    for (orig, field, opt) in fields {
        if let Some(opt_name) = opt {
            marked.names.insert(opt_name);
        }
        origins.push((field.name.clone(), orig.to_owned()));
        columns.insert(field.name.clone(), table.columns[orig].clone());
        if table.temp.contains(orig) {
            temp.insert(field.name.clone());
        }
        if let Some(extra) = table.column_origins.get(orig) {
            column_origins.insert(field.name.clone(), extra.clone());
        }
        schema.push(field);
    }
    Ok(Projected {
        table: PortRef {
            row: table.row.clone(),
            schema,
            columns,
            ephemeral: table.ephemeral,
            origins: table.origins.clone(),
            temp,
            column_origins,
        },
        origins,
    })
}
