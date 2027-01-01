use super::{
    Binding, Compiler, Expr, Field, InputSpec, Item, Map, OpKind, OpNode, PersistMode, PortRef, Result,
    Schema, Site, TypeSpec, digest, invalid, key, new_node, physical, query, runtime, split,
};
mod project;
mod union;
pub(crate) use project::{OptionalFields, project, project_tracked};

fn same_record(a: &PortRef, b: &PortRef) -> bool {
    a.schema.len() == b.schema.len()
        && b.schema.iter().all(|f| a.columns.get(&f.name) == b.columns.get(&f.name))
}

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
    uri.insert_str(0, tl_source::mount(physical(file)));
    Ok(uri)
}

impl Compiler<'_> {
    pub fn source(&mut self, k: &str, e: &Expr, b: &Binding) -> Result<PortRef> {
        let site = split(self.annotation_sites.get(k).map_or(k, String::as_str)).0;
        let mut record = None;
        let mut schema = match &b.ty {
            Some(TypeSpec::Named(n)) => {
                let (name, fields) = self.idx.record_definition(site, n)?;
                record = Some(name.clone());
                Some(fields.clone())
            }
            Some(t) => Some(vec![Field::new("value", self.idx.stored(site, t)?.into_owned())]),
            None => None,
        };
        let (source, selectors) = e.projections();
        let table = if let List(items) = source
            && matches!(items.first(), Some(Spread(_)))
        {
            let mut origins = crate::Set::new();
            let mut output = self.union(k, items, b.persist, &mut origins, &selectors)?;
            output.origins = origins;
            output
        } else if let Ref(n) = source {
            let (file, local) = split(k);
            let full = self.idx.resolve(file, n);
            let input = self.table(&full)?;
            let projected = project_tracked(input, selectors, &mut Default::default())?;
            let view = projected.table;
            if same_record(input, &view) {
                self.copy_record(k, &full);
            }
            self.alias(k, &full);
            self.persist.remap_columns(&full, k, &projected.origins);
            if b.persist != PersistMode::Auto && !local.starts_with('$') {
                self.alias_table(k, &view, b.persist);
            } else {
                self.persist.copy_row(&full, k);
            }
            view
        } else if selectors.is_empty() {
            self.lower_source(k, source, b, &mut schema)?
        } else {
            // Complete the preceding stage before hiding inputs that
            // earlier computed fields may reference through this binding.
            let typed_input = matches!(source, List(v) if v.is_empty())
                || matches!(source, Call(n, _) if matches!(n.as_str(), "parquet" | "jsonl"));
            let input = Binding {
                value: source.clone(),
                names: b.names.clone(),
                variants: Vec::new(),
                persist: b.persist,
                ty: if typed_input { b.ty.clone() } else { None },
                span: b.span,
            };
            self.lower_binding(k, &input)?;
            self.finish_columns(k, &input.value)?;
            let table = self.map.tables.remove(k).unwrap();
            let projected = project_tracked(&table, selectors, &mut Default::default())?;
            let view = projected.table;
            self.persist.remap_columns(k, k, &projected.origins);
            if !same_record(&table, &view) {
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

    /// An editable root's identity. Without a lock entry the declaration
    /// still compiles for checks and the editor, but a run refuses it.
    fn root_hash(&mut self, k: &str) -> tl_core::Hash {
        match self.idx.roots.get(k) {
            Some(id) => digest("root", [id]),
            None => {
                self.map.unlocked.insert(k.to_owned());
                digest("unlocked-root", [k])
            }
        }
    }

    fn lower_source(
        &mut self,
        k: &str,
        e: &Expr,
        b: &Binding,
        schema: &mut Option<Schema>,
    ) -> Result<PortRef> {
        let (file, name) = split(k);
        let mut origins = crate::Set::new();
        let mut column_origins = Map::new();
        let mut scalars = Vec::new();
        let node = match e {
            List(_) | Expr::Record(_) | Expr::Literal(_) | Expr::Binary(..) => {
                let items = match e {
                    List(items) => items.as_slice(),
                    _ => std::slice::from_ref(e),
                };
                let (s, rows) = self.inline(file, items, schema.take(), &mut origins, &mut column_origins)?;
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
                let serde_json::Value::String(path) = self.fold(file, arg, &mut origins, None)? else {
                    return Err(invalid("file path must be a string"));
                };
                let uri = file_uri(file, path)?;
                // Like `external`, a data file is identified by its `tl.lock`
                // root ID, never its path: a move keeps it. The planner
                // resolves the file's content as the version and diffs rows.
                let h = self.root_hash(&uri);
                new_node(
                    OpKind::Input(InputSpec::External { format: n.clone(), uri }),
                    h,
                    schema.take().unwrap_or_default(),
                )
            }
            Call(n, args) => {
                let (node, selected, site_idx) = self.call(k, n, args, None)?;
                self.sites[site_idx].persist = b.persist;
                self.persist.table_site.insert(k.into(), site_idx);
                origins = selected;
                if node.routes_alternatives() {
                    return Err(invalid("bind union outputs by record type with let (a: A, b: B)"));
                }
                if node.outputs.contains_key("0") {
                    return Err(invalid("bind tuple outputs by position with let (a, b)"));
                }
                if matches!(node.kind, OpKind::Union) {
                    // A distributed call already registered its sites.
                    let mut output = self.emit(k, node, b.persist)?;
                    output.origins = origins;
                    return Ok(output);
                }
                node
            }
            Sql(sql) => {
                let mut tables = Map::new();
                let mut constants = Map::new();
                let deps = query::dependencies(sql)?;
                let site = key(physical(file), name);
                let check_temp = !self.rules.iter().any(crate::tune::Rule::promotes_durable);
                for (i, n) in deps.names.iter().cloned().enumerate() {
                    if !deps.relations.contains(&i)
                        && let Ok(v) = self.literal(file, &Ref(n.clone()))
                        && !v.is_array()
                        && !v.is_object()
                    {
                        // Folding a scalar would otherwise bypass the SQL table check.
                        let full = self.idx.resolve(file, &n);
                        let declared = self.expansions.declares(&full);
                        let scalar = self.table(&full)?;
                        if check_temp && scalar.ephemeral {
                            return Err(invalid(format!("temp binding {n} in SQL")));
                        }
                        let ty = &scalar.schema.first().ok_or_else(|| invalid("scalar without a type"))?.ty;
                        constants.insert(i, query::constant(&v, ty)?);
                        scalar.collect_origins(&mut origins, ["value"]);
                        let value = scalar.columns.get("value").cloned().unwrap_or_else(|| scalar.row.at(0));
                        scalars.extend(declared.then_some(value));
                        self.persist.checks.push(crate::tune::DurableUse::SqlScalar {
                            site: site.clone(),
                            table: full,
                            name: n,
                        });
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
                let (node, used) =
                    query::lower_with(sql, &tables, &constants, self.sql, &mut origins, check_temp)?;
                for (local_name, columns) in used {
                    self.persist.checks.push(crate::tune::DurableUse::SqlTable {
                        site: site.clone(),
                        table: self.idx.resolve(file, &local_name),
                        name: local_name,
                        columns,
                    });
                }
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
                let (row, _) = self.version(k, &table.row, reference, path.clone(), b.persist, true)?;
                table.row = row;
                for (field, input) in &mut table.columns {
                    let producer = if input.target() == current {
                        table.row.clone()
                    } else {
                        let name = path.as_ref().map(|name| format!("{name}.{field}"));
                        let col_persist = if !b.persist.durable() || table.temp.contains(field) {
                            PersistMode::Ephemeral
                        } else {
                            b.persist
                        };
                        let col_key = format!("{k}.{field}");
                        let (row, site_idx) =
                            self.version(&col_key, input, reference, name, col_persist, false)?;
                        if let Some(idx) = site_idx {
                            self.persist.col_site.insert((k.into(), field.clone()), idx);
                        }
                        row
                    };
                    let column = input.column;
                    *input = tl_graph::InputRef { column, ..producer };
                }
                return Ok(table);
            }
            Loop { max, until, body, result } => {
                return self.loop_node(k, *max, until.as_deref(), body, result.as_deref(), b.persist);
            }
            _ => return Err(invalid(format!("expected table for {name}"))),
        };
        let (mut output, _) = self.emit_source(k, node, b.persist, true)?;
        self.record_scalars(file, &output.row.node, scalars);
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
        persist: PersistMode,
        register_table: bool,
    ) -> Result<(tl_graph::InputRef, Option<usize>)> {
        let source = input.target();
        let fields = self
            .graph
            .nodes
            .get(&source.node)
            .and_then(|op| op.outputs.get(source.port.as_deref().unwrap_or_default()))
            .ok_or_else(|| invalid("missing historical producer port"))?
            .clone();
        // Names that alias today may have had different producers at this revision.
        // Keep slot numbering stable for replay of previously recorded bindings.
        let hash = digest("unbound-version", [self.map.historical.len().to_string()]);
        let kind = OpKind::Input(InputSpec::Version { source, reference: reference.to_owned() });
        let (table, site_idx) = self.emit_source(k, new_node(kind, hash, fields), persist, register_table)?;
        self.map.historical.entry(table.row.node.clone()).or_default().extend(name);
        Ok((table.row, site_idx))
    }

    pub(super) fn emit_source(
        &mut self,
        k: &str,
        node: OpNode,
        persist: PersistMode,
        register_table: bool,
    ) -> Result<(PortRef, Option<usize>)> {
        let source = !matches!(node.kind, OpKind::Compute { .. });
        let result = self.emit(k, node, persist)?;
        let site_idx = source.then(|| {
            let (file, name) = split(k);
            let idx = self.sites.len();
            self.sites.push(Site {
                file: physical(file).into(),
                op: String::new(),
                edge: name.into(),
                node: result.row.node.clone(),
                actor: None,
                persist,
                parent: None,
                spread: None,
            });
            if register_table {
                self.persist.table_site.insert(k.into(), idx);
            }
            idx
        });
        Ok((result, site_idx))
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
            ExternalSchema::Inline(fields) => self.idx.bind_fields(file, fields)?.into_owned(),
        };
        let hash = self.root_hash(&k);
        let node = new_node(OpKind::Input(InputSpec::Editable), hash, schema);
        let (table, _) = self.emit_source(&k, node, PersistMode::Stored, true)?;
        self.map.editable.insert(k.clone());
        self.bind_table(k, table);
        Ok(())
    }
}
