//! Writer order defines row identity. Column order is local to the view.
//! Assign a field its physical slot when a writer first introduces it.
use super::{OptionalFields, project_tracked};
use crate::{
    Compiler, Expr, Map, OpKind, PersistMode, PortRef, Result, Schema, Set, TypeSpec, invalid, new_node,
    runtime, split, value,
};

impl Compiler<'_> {
    pub(super) fn union(
        &mut self,
        k: &str,
        items: &[Expr],
        persist: PersistMode,
        origins: &mut Set<String>,
        shared: &[&Expr],
    ) -> Result<PortRef> {
        let (file, name) = split(k);
        let temp = !persist.durable();
        let mut inputs = Map::new();
        let mut output: Option<Schema> = None;
        let mut order = Vec::new();
        let mut marked = OptionalFields { include_temp: temp, ..Default::default() };
        let mut used_columns = Vec::new();
        let mut late_fields = false;
        let mut i = 0usize;
        for item in items {
            let Expr::Spread(expr) = item else { return Err(invalid("cannot mix row and spread literals")) };
            let (source, selectors) = expr.projections();
            let Expr::Ref(name) = source else { return Err(invalid("expected a spread table")) };
            for key in self.spread_writers(file, name)? {
                let projected =
                    project_tracked(self.table(&key)?, selectors.iter().chain(shared).copied(), &mut marked)?;
                let mut table = projected.table;
                let col_map: Map<_, _> = projected.origins.into_iter().collect();
                if !temp {
                    table.schema.retain(|f| !table.temp.contains(&f.name));
                    for field in &table.temp {
                        table.columns.remove(field);
                    }
                }
                for field in &table.schema {
                    used_columns.push((key.clone(), col_map[&field.name].clone(), field.name.clone()));
                }
                table.collect_origins(origins, table.schema.iter().map(|f| f.name.as_str()));
                // Reconciliation appends new nullable fields. No later writer
                // can move a previously assigned slot.
                let start = output.as_ref().map_or(0, Vec::len);
                let fields: &Schema = if let Some(fields) = &mut output {
                    value::reconcile(fields, &table.schema, &marked.names)?;
                    late_fields |= fields.len() != start;
                    fields
                } else {
                    output.insert(table.schema)
                };
                let rank = |j: usize| {
                    let name = &fields[j].name;
                    let input = &table.columns[name];
                    let derived = input.node != table.row.node || input.port != table.row.port;
                    // Never order derived columns by LineageId so editing one op
                    // cannot shift another op's slot; keep physical column order
                    // for non-derived fields from the same base row.
                    (derived, (!derived).then_some(input.column), name)
                };
                if !(start..fields.len()).map(rank).is_sorted() {
                    // The ordered path never allocates a permutation. Only
                    // the suffix introduced by this writer can be reordered.
                    order.extend(order.len()..fields.len());
                    order[start..].sort_unstable_by_key(|&j| rank(j));
                }
                for j in 0..fields.len() {
                    let field = &fields[order.get(j).copied().unwrap_or(j)];
                    if let Some(input) = table.columns.remove(&field.name) {
                        inputs.insert(format!("{i}.{j}"), input);
                    }
                }
                inputs.insert(i.to_string(), table.row);
                i += 1;
            }
        }
        let mut visible = output.ok_or_else(|| invalid("empty union"))?;
        if let Some(name) = marked.missing.iter().flatten().next() {
            return Err(invalid(format!("no writer supplies optional column {name}")));
        }
        if visible.is_empty() {
            return Err(invalid("spread requires at least one visible output column"));
        }
        // A primary key is unique only within its source. Even a single
        // keyed table may appear more than once in a spread.
        for field in &mut visible {
            field.key = false;
        }
        // Preserve the v2 identity for ordinary unions and already nullable
        // fields. Only forced type changes affect the operation, in slot order.
        let mut op = tl_core::Digest::new("union");
        op.add(b"v2");
        if !marked.names.is_empty() {
            for j in 0..visible.len() {
                let field = &mut visible[order.get(j).copied().unwrap_or(j)];
                if marked.names.contains(field.name.as_str()) && !matches!(field.ty, TypeSpec::Nullable(_)) {
                    field.ty = TypeSpec::Nullable(Box::new(field.ty.clone()));
                    op.add(&(j as u64).to_le_bytes());
                }
            }
        }
        let physical = if order.is_empty() {
            std::mem::take(&mut visible)
        } else {
            order.extend(order.len()..visible.len());
            order.iter().map(|&i| visible[i].clone()).collect()
        };
        // A v1 certificate cannot establish which alias supplied the field
        // names. Even a direct read could have used the wrong permutation.
        let mut node = new_node(OpKind::Union, op.finish(), physical);
        node.inputs = inputs;
        let (mut view, _) = self.emit_source(k, node, persist, true)?;
        self.persist.checks.push(crate::tune::DurableUse::Spread {
            site: crate::key(crate::physical(file), name),
            output: k.into(),
            columns: used_columns,
        });
        if !order.is_empty() {
            view.schema = visible;
        }
        // A field supplied only by a later writer may appear anywhere
        // in the requested display order, independent of its storage slot.
        if late_fields
            && !marked.names.is_empty()
            && let Some(fields) = shared.iter().rev().find_map(|s| match s {
                Expr::Project { omit: false, fields, .. } => Some(fields),
                _ => None,
            })
        {
            let positions: Map<_, _> = fields.iter().enumerate().map(|(i, f)| (f.output(), i)).collect();
            view.schema.sort_by_key(|field| positions[field.name.as_str()]);
        }
        Ok(view)
    }

    fn spread_writers(&self, file: &str, name: &str) -> Result<Vec<String>> {
        if !name.contains('*') {
            return Ok(vec![self.idx.resolve(file, name)]);
        }
        let pattern = glob::Pattern::new(name).map_err(runtime)?;
        let keys = self.idx.symbols[file]
            .iter()
            .filter(|(symbol, _)| pattern.matches(symbol))
            .map(|(_, key)| key.clone())
            .collect::<Vec<_>>();
        if keys.is_empty() {
            return Err(invalid(format!("empty glob {name}")));
        }
        Ok(keys)
    }
}
