use super::{
    Binding, Compiler, Expr, Field, InputRef, InputSpec, Item, Map, OpKind, OpNode, PortRef, Result, Schema,
    Site, TypeSpec, digest, invalid, lineage, new_node, physical, port, query, runtime, split, value,
};
use Expr::{Call, List, Loop, Port, Ref, Spread, Sql, Table, Version};
impl Compiler<'_> {
    pub fn source(&mut self, k: &str, e: &Expr, b: &Binding, key: Option<String>) -> Result<PortRef> {
        let (file, name) = split(k);
        let schema = match &b.ty {
            Some(TypeSpec::Named(n)) => Some(self.idx.record(file, n)?),
            Some(t) => Some(vec![Field::new("value", t.clone())]),
            None => None,
        };
        let node = match e {
            Table { fields, from, key, .. } => {
                if let Some(src) = from {
                    return self.source(k, src, b, key.clone());
                }
                self.idx.check_fields(file, fields, false)?;
                self.editable(k, fields.clone())
            }
            Ref(n) => {
                let full = self.idx.resolve(file, n);
                if let Some(Item::Record(_, s)) = self.idx.defs.get(&full) {
                    self.editable(k, s.clone())
                } else {
                    return self.table(&full);
                }
            }
            List(items) if matches!(items.first(), Some(Spread(_))) => self.union(file, items, b.temp)?,
            List(items) => {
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
                let [(_, arg)] = args.as_slice() else { return Err(invalid("expected one file argument")) };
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
            Call(n, args) => self.call(k, n, args, None, key)?,
            Sql(sql) => {
                let mut tables = Map::new();
                let mut constants = Map::new();
                let deps = query::dependencies(sql)?;
                for n in deps.names.iter().cloned() {
                    if tables.contains_key(&n) || constants.contains_key(&n) {
                        continue;
                    }
                    if let Ok(v) = self.literal(file, &Ref(n.clone()))
                        && !v.is_array()
                        && !v.is_object()
                    {
                        constants.insert(n, v.to_string());
                    } else {
                        let full = self.idx.resolve(file, &n);
                        let t = if let Some(Item::Let(b)) = self.idx.defs.get(&full).cloned()
                            && let Table { cols, .. } = &b.value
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
                        tables.insert(n, t);
                    }
                }
                query::lower(sql, &tables, &constants, self.sql)?
            }
            Port(src, p) => {
                let t = self.source(k, src, b, None)?;
                if let Ref(name) = src.as_ref()
                    && let Some(alias) =
                        self.map.tables.get(&format!("{}[{p}]", self.idx.resolve(file, name)))
                {
                    return Ok(alias.clone());
                }
                let out = self.graph.nodes[&t.row.node]
                    .outputs
                    .get(p)
                    .ok_or_else(|| invalid(format!("unknown port {p}")))?;
                return Ok(port(InputRef { port: Some(p.clone()), ..t.row }, out.clone()));
            }
            Version(src, reference) => {
                let t = self.source(k, src, b, None)?;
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
        if !matches!(node.kind, OpKind::Compute { .. }) {
            self.sites.push(Site {
                file: physical(file).into(),
                op: String::new(),
                edge: name.into(),
                node: lineage(&node.op_hash, &node.inputs),
                actor: None,
            });
        }
        self.emit(k, node, b.temp)
    }
    fn editable(&self, k: &str, schema: Schema) -> OpNode {
        let (file, name) = split(k);
        new_node(OpKind::Input(InputSpec::Editable), digest("root", [file, name]), schema)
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
                Port(src, p) => {
                    let Ref(n) = src.as_ref() else { return Err(invalid("expected table port")) };
                    let k = self.idx.resolve(file, n);
                    let t = self.table(&k)?;
                    let r = if let Some(extra) = self.map.tables.get(&format!("{k}[{p}]")) {
                        extra.clone()
                    } else {
                        let s = self.graph.nodes[&t.row.node]
                            .outputs
                            .get(p)
                            .ok_or_else(|| invalid(format!("unknown port {p}")))?;
                        port(InputRef { port: Some(p.clone()), ..t.row }, s.clone())
                    };
                    writers.push(r);
                }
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
