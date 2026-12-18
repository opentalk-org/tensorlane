use super::{
    Binding, Compiler, Expr, Field, InputSpec, Item, Map, OpKind, OpNode, PortRef, Result, Schema, Site,
    TypeSpec, digest, invalid, lineage, new_node, physical, query, runtime, split, value,
};
use Expr::{Call, Extend, List, Loop, Ref, Spread, Sql, Version};
impl Compiler<'_> {
    pub fn source(&mut self, k: &str, e: &Expr, b: &Binding) -> Result<PortRef> {
        let (file, name) = split(k);
        let schema = match &b.ty {
            Some(TypeSpec::Named(n)) => Some(self.idx.record(file, n)?),
            Some(t) => Some(vec![Field::new("value", t.clone())]),
            None => None,
        };
        let node = match e {
            Ref(n) => {
                let full = self.idx.resolve(file, n);
                let t = self.table(&full)?;
                self.alias(k, &full);
                return Ok(t);
            }
            List(items) if matches!(items.first(), Some(Spread(_))) => self.union(file, items, b.temp)?,
            List(_) | Expr::Record(_) | Expr::Literal(_) | Expr::Binary(..) => {
                let items = match e {
                    List(items) => items.as_slice(),
                    _ => std::slice::from_ref(e),
                };
                let (s, rows) = self.inline(file, items, schema)?;
                let h = digest(
                    "rows",
                    [
                        serde_json::to_string(&rows).map_err(runtime)?,
                        format!("{:?}", s.iter().map(|f| &f.ty).collect::<Vec<_>>()),
                    ],
                );
                new_node(OpKind::Input(InputSpec::Inline(rows)), h, s)
            }
            Call(n, args) if matches!(n.as_str(), "parquet" | "jsonl") => {
                let [(_, arg)] = args.plain()? else { return Err(invalid("expected one file argument")) };
                let uri = self
                    .literal(file, arg)?
                    .as_str()
                    .ok_or_else(|| invalid("file path must be a string"))?
                    .to_owned();
                let h = digest("external", [n, &uri]);
                new_node(
                    OpKind::Input(InputSpec::External { format: n.clone(), uri }),
                    h,
                    schema.unwrap_or_default(),
                )
            }
            Call(n, args) => {
                let node = self.call(k, n, args, None)?;
                if node.routes_alternatives() {
                    return Err(invalid("bind union outputs by record type with let (a: A, b: B)"));
                }
                if node.outputs.contains_key("0") {
                    return Err(invalid("bind tuple outputs by position with let (a, b)"));
                }
                node
            }
            Sql(sql) => {
                let mut tables = Map::new();
                let mut constants = Map::new();
                let deps = query::dependencies(sql)?;
                for (i, n) in deps.names.iter().cloned().enumerate() {
                    if !deps.relations.contains(&i)
                        && let Ok(v) = self.literal(file, &Ref(n.clone()))
                        && !v.is_array()
                        && !v.is_object()
                    {
                        // Folding a scalar would otherwise bypass the SQL table check.
                        if self.table(&self.idx.resolve(file, &n))?.ephemeral {
                            return Err(invalid(format!("temp binding {n} in SQL")));
                        }
                        constants.insert(i, v.to_string());
                    } else if let std::collections::btree_map::Entry::Vacant(slot) = tables.entry(n.clone()) {
                        let full = self.idx.resolve(file, &n);
                        let t = if let Some(Item::Let(b)) = self.idx.defs.get(&full).cloned()
                            && let Extend { cols, .. } = &b.value
                        {
                            self.base(&full, &b)?;
                            for col in cols {
                                if col.names.iter().any(|name| deps.needs(&n, name)) {
                                    self.column(&full, &col.names[0])?;
                                }
                            }
                            self.map.tables[&full].clone()
                        } else {
                            self.table(&full)?
                        };
                        slot.insert(t);
                    }
                }
                let node = query::lower(sql, &tables, &constants, self.sql)?;
                if matches!(&node.kind, OpKind::Sql(spec) if spec.mask)
                    && tables.len() == 1
                    && let Some(source) = tables.keys().next()
                {
                    let parent = self.idx.resolve(file, source);
                    self.masks.insert(k.into(), self.origin(&parent).into());
                }
                node
            }
            Version(src, reference) => {
                let t = self.source(k, src, b)?;
                self.origins.remove(k);
                let source = t.row.target();
                let h = source.version_hash(reference);
                new_node(
                    OpKind::Input(InputSpec::Version { source, reference: reference.clone() }),
                    h,
                    t.schema,
                )
            }
            Loop { max, until, body, result } => {
                return self.loop_node(k, *max, until.as_deref(), body, result.as_deref(), b.temp);
            }
            _ => return Err(invalid(format!("expected table for {name}"))),
        };
        let output = self.emit_source(k, node, b.temp)?;
        if let Version(inner, _) = e
            && let Ref(name) = inner.as_ref()
        {
            self.map
                .historical
                .entry(output.row.node.clone())
                .or_default()
                .insert(self.idx.resolve(file, name));
        }
        Ok(output)
    }

    fn emit_source(&mut self, k: &str, node: OpNode, temp: bool) -> Result<PortRef> {
        if !matches!(node.kind, OpKind::Compute { .. }) {
            let (file, name) = split(k);
            self.sites.push(Site {
                file: physical(file).into(),
                op: String::new(),
                edge: name.into(),
                node: lineage(&node.op_hash, &node.inputs),
                actor: None,
            });
        }
        self.emit(k, node, temp)
    }
    pub fn external(&mut self, file: &str, name: &str, decl: &crate::syntax::ExternalSchema) -> Result<()> {
        use crate::syntax::ExternalSchema;
        let schema = match decl {
            ExternalSchema::Named(ty) => self.idx.record(file, ty)?,
            ExternalSchema::Inline(fields) => {
                self.idx.check_fields(file, fields, false)?;
                fields.clone()
            }
        };
        let node = new_node(OpKind::Input(InputSpec::Editable), digest("root", [file, name]), schema);
        let k = crate::key(file, name);
        let table = self.emit_source(&k, node, false)?;
        self.map.tables.insert(k, table);
        Ok(())
    }
    fn union(&mut self, file: &str, items: &[Expr], temp: bool) -> Result<OpNode> {
        let mut inputs = Map::new();
        let mut output = None;
        let mut writers = vec![];
        for item in items {
            let Spread(expr) = item else { return Err(invalid("cannot mix row and spread literals")) };
            match expr.as_ref() {
                Ref(n) if n.contains('*') => {
                    let pat = glob::Pattern::new(n).map_err(runtime)?;
                    let refs = self.idx.symbols[file]
                        .iter()
                        .filter(|(s, _)| pat.matches(s))
                        .map(|(_, k)| k.clone())
                        .collect::<Vec<_>>();
                    if refs.is_empty() {
                        return Err(invalid(format!("empty glob {n}")));
                    }
                    for k in refs {
                        writers.push(self.table(&k)?);
                    }
                }
                Ref(n) => writers.push(self.table(&self.idx.resolve(file, n))?),
                _ => return Err(invalid("expected a spread table")),
            }
        }
        for (i, t) in writers.into_iter().enumerate() {
            let schema =
                t.schema.iter().filter(|f| temp || !t.temp.contains(&f.name)).cloned().collect::<Schema>();
            if let Some(s) = &mut output {
                value::reconcile(s, &schema)?;
            } else {
                output = Some(schema.clone());
            }
            inputs.insert(i.to_string(), t.row);
            for (j, f) in schema.iter().enumerate() {
                inputs.insert(format!("{i}.{j}"), t.columns[&f.name].clone());
            }
        }
        let mut node =
            new_node(OpKind::Union, digest("union", ["v1"]), output.ok_or_else(|| invalid("empty union"))?);
        node.inputs = inputs;
        Ok(node)
    }
}
