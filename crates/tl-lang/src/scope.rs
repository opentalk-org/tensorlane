use super::{
    Binding, Compiler, DesiredGraph, Expr, InputRef, InputSpec, Item, LoopBindings, LoopExport, Map, OpKind,
    PortRef, Result, Schema, Set, Site, SlotKey, digest, invalid, key, new_node, physical, port, split,
};
use Expr::{Binary, List, Ref, Spread, Tuple};
use tl_graph::TypeSpec;

impl Compiler<'_> {
    fn scope(&mut self, file: &str, items: &[Item]) -> Result<String> {
        self.scopes += 1;
        let scope = format!("{}\0{}", physical(file), self.scopes);
        let syms = self.idx.symbols.get(file).cloned().unwrap_or_default();
        self.idx.symbols.insert(scope.clone(), syms);
        self.idx.declare(&scope, items)?;
        Ok(scope)
    }
    pub fn expand(&mut self, file: &str, full: &str, b: &Binding) -> Result<()> {
        if !self.macros.insert(full.into()) {
            return Err(invalid(format!("recursive fn {full}")));
        }
        self.bind_returns(file, full, b)?;
        for name in &b.names {
            let output = key(file, name);
            let local = self.exports[&output].clone();
            let mut t = self.table(&local)?;
            self.alias(&output, &local);
            t.ephemeral |= b.temp;
            self.map.tables.insert(output, t);
        }
        self.macros.remove(full);
        Ok(())
    }

    // Register all results before lowering any of them. A batch rule can
    // address an input through a returned alias declared later in the file.
    pub fn bind_returns(&mut self, file: &str, full: &str, b: &Binding) -> Result<()> {
        if self.exports.contains_key(&key(file, &b.names[0])) {
            return Ok(());
        }
        let Expr::Call(_, args) = b.value.source() else { return Err(invalid("expected a direct fn call")) };
        let args = args.plain()?;
        let Item::Fn(n, params, body, result) = self.idx.defs[full].clone() else { unreachable!() };
        if params.len() != args.len() {
            return Err(invalid(format!("wrong argument count for {n}")));
        }
        let scope = self.scope(split(full).0, &body)?;
        let mut assigned = Set::new();
        for (i, (kw, e)) in args.iter().enumerate() {
            let name = if kw.is_empty() { &params[i] } else { kw };
            if !params.contains(name) || !assigned.insert(name) {
                return Err(invalid("invalid fn argument"));
            }
            let k = if let Ref(name) = e {
                self.idx.resolve(file, name)
            } else {
                let local = key(&scope, name);
                self.idx.defs.insert(
                    local.clone(),
                    Item::Let(Binding {
                        variants: vec![],
                        names: vec![name.clone()],
                        temp: false,
                        ty: None,
                        value: e.clone(),
                    }),
                );
                local
            };
            self.idx.symbols.get_mut(&scope).unwrap().insert(name.clone(), k);
        }
        let vals = if let Tuple(vals) = result { vals } else { vec![result] };
        if vals.len() != b.names.len() {
            return Err(invalid(format!("wrong return arity for {n}")));
        }
        for (v, name) in vals.iter().zip(&b.names) {
            let output = format!("$return.{name}");
            let local = key(&scope, &output);
            let binding = Binding {
                variants: vec![],
                names: vec![output],
                value: v.clone(),
                temp: b.temp,
                ty: b.ty.clone(),
            };
            self.idx.defs.insert(local.clone(), Item::Let(binding));
            self.exports.insert(key(file, name), local);
        }
        Ok(())
    }
    pub fn loop_node(
        &mut self,
        k: &str,
        max: Option<u32>,
        until: Option<&Expr>,
        body: &[Item],
        result: Option<&Expr>,
        temp: bool,
    ) -> Result<PortRef> {
        let (file, name) = split(k);
        let scope = self.scope(file, body)?;
        let names = body
            .iter()
            .filter_map(|i| if let Item::Let(b) = i { Some(b.names.clone()) } else { None })
            .flatten()
            .collect::<Vec<_>>();
        let mut placeholders = vec![];
        for n in &names {
            self.exports.insert(format!("{k}.{n}"), key(&scope, n));
        }
        // Seed a feedback union from its external writers. The recursive writer is
        // evaluated against the preceding iteration, never an outer DAG edge.
        for n in &names {
            let local = key(&scope, n);
            let Item::Let(b) = self.idx.defs[&local].clone() else { unreachable!() };
            let expr = b.value.source();
            if let List(items) = expr
                && let Some(Spread(first)) = items.first()
                && let Ref(seed) = first.as_ref()
                && !names.contains(seed)
            {
                let initial = self.table(&self.idx.resolve(&scope, seed))?;
                let mut node = new_node(
                    OpKind::Input(InputSpec::Feedback(placeholders.len())),
                    digest("feedback", [placeholders.len().to_string()]),
                    initial.schema.clone(),
                );
                node.inputs.insert("seed".into(), initial.row);
                for (j, field) in initial.schema.iter().enumerate() {
                    node.inputs.insert(format!("seed.{j}"), initial.columns[&field.name].clone());
                }
                let mut t = self.emit(&local, node, true)?;
                t.ephemeral = b.temp;
                self.map.tables.insert(local.clone(), t);
                placeholders.push(local);
            }
        }
        let site_start = self.sites.len();
        for n in &names {
            self.table(&key(&scope, n))?;
        }
        let mut feedback = vec![];
        for local in placeholders {
            self.map.tables.remove(&local);
            feedback.push(self.table(&local)?.row);
        }
        for site in &mut self.sites[site_start..] {
            site.edge = format!("{name}.{}", site.edge);
        }
        let mut inner = DesiredGraph::default();
        for id in self.owners.remove(&scope).unwrap_or_default() {
            let node = self.graph.nodes[&id].clone();
            for a in &node.actors {
                inner.actors.insert(a.clone(), self.graph.actors[a].clone());
            }
            inner.nodes.insert(id, node);
        }
        let expose =
            match result {
                Some(Ref(n)) => vec![n.clone()],
                Some(Tuple(items)) => items
                    .iter()
                    .map(|e| {
                        if let Ref(n) = e { Ok(n.clone()) } else { Err(invalid("expected loop return name")) }
                    })
                    .collect::<Result<_>>()?,
                None => names.clone(),
                _ => return Err(invalid("expected loop return name")),
            };
        let mut outputs = Map::new();
        let mut exports = Map::new();
        for (i, n) in names.iter().enumerate() {
            let t = &self.map.tables[&key(&scope, n)];
            let id = i.to_string();
            let schema: Schema = t.schema.iter().filter(|f| !t.temp.contains(&f.name)).cloned().collect();
            let columns = schema.iter().map(|f| t.columns[&f.name].clone()).collect();
            exports.insert(id.clone(), LoopExport { row: t.row.clone(), columns });
            outputs.insert(id.clone(), schema);
        }
        let mut stop_inputs = Map::new();
        let stop_cond = if let Some(expr) = until {
            let (text, ty) = self.condition(&scope, &names, expr, &mut stop_inputs)?;
            if ty != TypeSpec::Bool {
                return Err(invalid("until must yield one non-null boolean"));
            }
            Some(text)
        } else {
            None
        };
        let ports = LoopBindings { exports, feedback, stop_inputs };
        let inputs = ports.captures(&inner);
        let op_hash = ports.hash(max, stop_cond.as_deref());
        for id in inner.nodes.keys() {
            if !self.owners.values().any(|ids| ids.contains(id)) {
                self.graph.nodes.remove(id);
            }
        }
        let mut node = new_node(
            OpKind::Loop { body: Box::new(inner), stop_cond, max_iters: max, bindings: ports },
            op_hash,
            vec![],
        );
        node.inputs = inputs;
        node.outputs = outputs.clone();
        let mut root = self.emit(k, node, temp)?;
        self.sites.push(Site {
            file: physical(file).into(),
            op: String::new(),
            edge: name.into(),
            node: root.row.node.clone(),
            actor: None,
        });
        for (index, field) in names.iter().enumerate() {
            if !expose.contains(field) {
                continue;
            }
            let alias = format!("{k}.{field}");
            let p = index.to_string();
            let mut t = port(InputRef { port: Some(p.clone()), ..root.row.clone() }, outputs[&p].clone());
            t.ephemeral = temp || self.map.tables[&key(&scope, field)].ephemeral;
            if expose.len() == 1 {
                self.alias(k, &alias);
                root = t.clone();
            }
            self.map.tables.insert(alias, t);
        }
        if expose.is_empty() || expose.iter().any(|n| !names.contains(n)) {
            return Err(invalid("unknown or empty loop result"));
        }
        Ok(root)
    }
    fn condition(
        &self,
        file: &str,
        names: &[String],
        e: &Expr,
        inputs: &mut Map<SlotKey, InputRef>,
    ) -> Result<(String, TypeSpec)> {
        use TypeSpec::{Bool, Float, Int, Str, Timestamp};
        match e {
            Binary(a, op, b) => {
                let (left, x) = self.condition(file, names, a, inputs)?;
                let (right, y) = self.condition(file, names, b, inputs)?;
                let numeric = matches!(x, Int | Float) && matches!(y, Int | Float);
                let ty = match op.as_str() {
                    "&&" | "||" if x == Bool && y == Bool => Bool,
                    "==" | "!=" if numeric || x == y && matches!(x, Bool | Str | Timestamp) => Bool,
                    ">" | "<" | ">=" | "<=" if numeric || x == y && matches!(x, Str | Timestamp) => Bool,
                    "+" | "-" | "*" | "/" if numeric => {
                        if x == Float || y == Float || op == "/" {
                            Float
                        } else {
                            Int
                        }
                    }
                    _ => return Err(invalid(format!("invalid operands for {op} in until"))),
                };
                Ok((format!("({left} {op} {right})"), ty))
            }
            Ref(n) if n.contains('.') => {
                let (t, c) = n.rsplit_once('.').unwrap();
                let i = names.iter().position(|v| v == t).ok_or_else(|| invalid(format!("unknown {t}")))?;
                let table = &self.map.tables[&key(file, t)];
                let j = table
                    .schema
                    .iter()
                    .position(|f| f.name == c)
                    .ok_or_else(|| invalid(format!("unknown {n}")))?;
                let slot = format!("${i}.{j}");
                inputs.insert(slot.clone(), table.columns[c].clone());
                if let Some(node) = self.graph.nodes.get(&table.row.node)
                    && let OpKind::Input(InputSpec::Inline(rows)) = &node.kind
                    && rows.len() != 1
                {
                    return Err(invalid(format!("until requires one row, {t} has {}", rows.len())));
                }
                Ok((slot, table.schema[j].ty.clone()))
            }
            _ => {
                let v = self.literal(file, e)?;
                Ok((v.to_string(), crate::value::infer(&v)?))
            }
        }
    }
}
