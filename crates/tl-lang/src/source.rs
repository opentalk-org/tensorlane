use super::{
    Binding, Compiler, Expr, Field, InputSpec, Item, Map, OpKind, OpNode, PortRef, Result, Schema, Site,
    TypeSpec, digest, invalid, new_node, physical, query, runtime, split,
};
mod union;

use Expr::{Call, Extend, List, Loop, Ref, Spread, Sql, Version};

// Only repository-relative inputs belong to the Git mount of the call expression.
// The owner resolves absolute paths and URI schemes against its version providers.
fn file_uri(file: &str, mut uri: String) -> Result<String> {
    let has_scheme = uri.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme.bytes().all(|c| c.is_ascii_alphanumeric() || b"+.-".contains(&c))
    });
    if uri.starts_with('/') || uri.starts_with(r"\\") || has_scheme {
        return Ok(uri);
    }
    crate::repo_path(&uri)?;
    if uri.starts_with('@') {
        return Err(invalid("file path crosses repository mount"));
    }
    uri.insert_str(0, crate::leaf::root(physical(file)));
    Ok(uri)
}

impl Compiler<'_> {
    pub fn source(&mut self, k: &str, e: &Expr, b: &Binding) -> Result<PortRef> {
        let site = split(self.annotation_sites.get(k).map_or(k, String::as_str)).0;
        let mut record = None;
        let mut owner = site.to_owned();
        let mut schema = match &b.ty {
            Some(TypeSpec::Named(n)) => {
                let (name, fields) = self.idx.record_definition(site, n)?;
                record = Some(name.clone());
                owner = split(&self.idx.resolve(site, n)).0.to_owned();
                Some(fields.clone())
            }
            Some(t) => {
                let schema = vec![Field::new("value", t.clone())];
                self.idx.check_fields(site, &schema, false)?;
                Some(schema)
            }
            None => None,
        };
        let (source, selectors) = e.projections();
        let table = if let List(items) = source
            && matches!(items.first(), Some(Spread(_)))
        {
            let mut origins = crate::Set::new();
            let mut output = self.union(k, items, b.temp, &mut origins, &selectors)?;
            output.origins = origins;
            output
        } else if let Ref(n) = source {
            let full = self.idx.resolve(split(k).0, n);
            let input = self.table(&full)?;
            let view = project(input, selectors, &mut Default::default())?;
            if view.schema.len() == input.schema.len() {
                self.copy_record(k, &full);
            }
            self.alias(k, &full);
            view
        } else if selectors.is_empty() {
            self.lower_source(k, source, b, &owner, &mut schema)?
        } else {
            // Complete the preceding stage before hiding inputs that
            // earlier computed fields may reference through this binding.
            let typed_input = matches!(source, List(v) if v.is_empty())
                || matches!(source, Call(n, _) if matches!(n.as_str(), "parquet" | "jsonl"));
            let input = Binding {
                value: source.clone(),
                names: b.names.clone(),
                variants: Vec::new(),
                temp: b.temp,
                ty: if typed_input { b.ty.clone() } else { None },
            };
            self.lower_binding(k, &input)?;
            self.finish_columns(k, &input.value)?;
            let table = self.map.tables.remove(k).unwrap();
            let view = project(&table, selectors, &mut Default::default())?;
            if table.schema.len() != view.schema.len() {
                self.records.remove(k);
            }
            view
        };
        if let Some(expected) = schema
            && (expected.len() != table.schema.len()
                || expected
                    .iter()
                    .zip(&table.schema)
                    .any(|(field, actual)| field.name != actual.name || !field.ty.accepts(&actual.ty)))
        {
            let name = split(self.annotation_sites.get(k).map_or(k, String::as_str)).1;
            return Err(invalid(format!("type mismatch at {name}")));
        }
        if let Some(record) = record {
            self.records.insert(k.into(), record);
        }
        Ok(table)
    }

    fn lower_source(
        &mut self,
        k: &str,
        e: &Expr,
        b: &Binding,
        owner: &str,
        schema: &mut Option<Schema>,
    ) -> Result<PortRef> {
        let (file, name) = split(k);
        let mut origins = crate::Set::new();
        let mut column_origins = Map::new();
        let node = match e {
            List(_) | Expr::Record(_) | Expr::Literal(_) | Expr::Binary(..) => {
                let items = match e {
                    List(items) => items.as_slice(),
                    _ => std::slice::from_ref(e),
                };
                let (s, rows) =
                    self.inline(file, items, owner, schema.take(), &mut origins, &mut column_origins)?;
                let h = digest(
                    "rows",
                    [
                        serde_json::to_string(&rows).map_err(runtime)?,
                        format!("{:?}", s.iter().map(|f| &f.ty).collect::<Vec<_>>()),
                    ],
                );
                new_node(OpKind::Input(InputSpec::Inline(rows.into())), h, s)
            }
            Call(n, args) if matches!(n.as_str(), "parquet" | "jsonl") => {
                let [(_, arg)] = args.plain()? else { return Err(invalid("expected one file argument")) };
                let crate::Value::String(path) = self.fold(file, arg, &mut origins, None)? else {
                    return Err(invalid("file path must be a string"));
                };
                let uri = file_uri(file, path)?;
                let h = digest("external", [n, &uri]);
                new_node(
                    OpKind::Input(InputSpec::External { format: n.clone(), uri }),
                    h,
                    schema.take().unwrap_or_default(),
                )
            }
            Call(n, args) => {
                let (node, selected) = self.call(k, n, args, None)?;
                origins = selected;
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
                        let scalar = self.table(&self.idx.resolve(file, &n))?;
                        if scalar.ephemeral {
                            return Err(invalid(format!("temp binding {n} in SQL")));
                        }
                        scalar.collect_origins(&mut origins, ["value"]);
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
                            self.table(&full)?.clone()
                        };
                        slot.insert(t);
                    }
                }
                let node = query::lower(sql, &tables, &constants, self.sql, &mut origins)?;
                if let OpKind::Sql(spec) = &node.kind
                    && tables.len() == 1
                    && let Some(source) = tables.keys().next()
                {
                    let parent = self.idx.resolve(file, source);
                    if spec.filtered() {
                        self.masks.insert(k.into(), self.origin(&parent).into());
                    } else if spec.aligned {
                        self.alias(k, &parent);
                    }
                }
                node
            }
            Version(src, reference) => {
                let mut table = self.source(k, src, b)?;
                self.origins.remove(k);
                let path = match src.as_ref() {
                    Ref(name) => Some(self.idx.resolve(file, name)),
                    _ => None,
                };
                // An extended field has its own producer and can occupy a
                // distinct output port. Preserve both the field ordinals of
                // the row source and the separate origins of those producers.
                let current = table.row.target();
                table.row = self.version(k, &table.row, reference, path.clone(), b.temp)?;
                for (field, input) in &mut table.columns {
                    let producer = if input.target() == current {
                        table.row.clone()
                    } else {
                        let name = path.as_ref().map(|name| format!("{name}.{field}"));
                        self.version(k, input, reference, name, b.temp || table.temp.contains(field))?
                    };
                    let column = input.column;
                    *input = tl_graph::InputRef { column, ..producer };
                }
                return Ok(table);
            }
            Loop { max, until, body, result } => {
                return self.loop_node(k, *max, until.as_deref(), body, result.as_deref(), b.temp);
            }
            _ => return Err(invalid(format!("expected table for {name}"))),
        };
        let mut output = self.emit_source(k, node, b.temp)?;
        output.origins = origins;
        output.column_origins = column_origins;
        Ok(output)
    }

    fn version(
        &mut self,
        k: &str,
        input: &tl_graph::InputRef,
        reference: &str,
        name: Option<String>,
        temp: bool,
    ) -> Result<tl_graph::InputRef> {
        let source = input.target();
        let fields = self
            .graph
            .nodes
            .get(&source.node)
            .and_then(|op| op.outputs.get(source.port.as_deref().unwrap_or_default()))
            .ok_or_else(|| invalid("missing historical producer port"))?
            .clone();
        // Keep each occurrence local until the archive can resolve its port.
        let hash = if self.proposal {
            digest("unbound-version", [self.map.historical.len().to_string()])
        } else {
            source.version_hash(reference)
        };
        let kind = OpKind::Input(InputSpec::Version { source, reference: reference.to_owned() });
        let row = self.emit_source(k, new_node(kind, hash, fields), temp)?.row;
        self.map.historical.entry(row.node.clone()).or_default().extend(name);
        Ok(row)
    }

    fn emit_source(&mut self, k: &str, node: OpNode, temp: bool) -> Result<PortRef> {
        let source = !matches!(node.kind, OpKind::Compute { .. });
        let result = self.emit(k, node, temp)?;
        if source {
            let (file, name) = split(k);
            self.sites.push(Site {
                file: physical(file).into(),
                op: String::new(),
                edge: name.into(),
                node: result.row.node.clone(),
                actor: None,
            });
        }
        Ok(result)
    }
    pub fn external(&mut self, file: &str, name: &str, decl: &crate::syntax::ExternalSchema) -> Result<()> {
        use crate::syntax::ExternalSchema;
        let k = crate::key(file, name);
        let schema = match decl {
            ExternalSchema::Named(ty) => {
                let (record, schema) = self.idx.record_definition(file, ty)?;
                self.records.insert(k.clone(), record.clone());
                schema.clone()
            }
            ExternalSchema::Inline(fields) => {
                self.idx.check_fields(file, fields, false)?;
                fields.clone()
            }
        };
        let node = new_node(OpKind::Input(InputSpec::Editable), digest("root", [file, name]), schema);
        let table = self.emit_source(&k, node, false)?;
        self.map.editable.insert(k.clone());
        self.bind_table(k, table);
        Ok(())
    }
}

// Every writer traverses the same optional markers in the shared suffix.
// Track each occurrence separately so a later pick cannot revive a hidden name.
#[derive(Default)]
pub(crate) struct OptionalFields<'a> {
    include_temp: bool,
    names: crate::Set<&'a str>,
    missing: Vec<Option<&'a str>>,
}

impl<'a> OptionalFields<'a> {
    fn observe(&mut self, index: usize, name: &'a str, present: bool) {
        if index == self.missing.len() {
            self.names.insert(name);
            self.missing.push((!present).then_some(name));
        } else if present {
            self.missing[index] = None;
        }
    }
}

// A projection only changes the public view of the existing producers.
// Keep each InputRef, including its original port and physical column.
pub(crate) fn project<'a>(
    table: &PortRef,
    selectors: impl IntoIterator<Item = &'a Expr>,
    marked: &mut OptionalFields<'a>,
) -> Result<PortRef> {
    let mut selectors = selectors.into_iter().peekable();
    if selectors.peek().is_none() {
        return Ok(table.clone());
    }
    // Resolve against the visible schema, then copy only surviving
    // references once, even for chains or shared writer projections.
    let mut fields: Vec<_> = table.schema.iter().collect();
    let missing = |name: &str| invalid(format!("unknown projection column {name}"));
    let mut marker = 0;
    for selector in selectors {
        let Expr::Project { fields: names, omit, optional, .. } = selector else { unreachable!() };
        if *omit {
            let mut hidden: crate::Set<_> = names.iter().collect();
            fields.retain(|f| !hidden.remove(&f.name));
            if let Some(name) = hidden.first() {
                return Err(missing(name));
            }
        } else {
            let mut chosen: Map<_, _> = names.iter().map(|name| (name, None)).collect();
            for f in fields.drain(..) {
                if let Some(slot) = chosen.get_mut(&f.name) {
                    *slot = Some(f);
                }
            }
            for name in names {
                let field = chosen[name];
                if optional.contains(name) {
                    let supplied = field.is_some() && (marked.include_temp || !table.temp.contains(name));
                    marked.observe(marker, name, supplied);
                    marker += 1;
                } else if field.is_none() {
                    return Err(missing(name));
                }
                fields.extend(field);
            }
        }
        if fields.is_empty() && marker == 0 {
            return Err(invalid("projection must retain at least one column"));
        }
    }
    let columns = fields.iter().map(|f| (f.name.clone(), table.columns[&f.name].clone())).collect();
    let mut view = PortRef {
        row: table.row.clone(),
        schema: fields.into_iter().cloned().collect(),
        columns,
        ephemeral: table.ephemeral,
        origins: table.origins.clone(),
        temp: table.temp.clone(),
        column_origins: table.column_origins.clone(),
    };
    view.column_origins.retain(|name, _| view.columns.contains_key(name));
    view.temp.retain(|name| view.columns.contains_key(name));
    Ok(view)
}
