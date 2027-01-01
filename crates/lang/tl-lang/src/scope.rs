use super::{
    Binding, Compiler, DesiredGraph, Expr, InputRef, InputSpec, Item, LoopBindings, LoopExport, Map, OpKind,
    PersistMode, PortRef, Result, Schema, Set, Site, SlotKey, digest, invalid, key, new_node, physical, port,
    split,
};
use crate::syntax::Span;
use Expr::{Binary, Ref, Tuple};
use tl_graph::TypeSpec;

mod expand;
mod feedback;
mod frames;
mod provenance;
mod unpack;
pub use frames::{Expansion, Expansions, Opened};

impl Compiler<'_> {
    fn scope(&mut self, file: &str, items: &[Item], params: &[String]) -> Result<String> {
        self.scopes += 1;
        let scope = format!("{}\0{}", physical(file), self.scopes);
        let mut syms = self.idx.symbols.get(file).cloned().unwrap_or_default();
        // A local binding shadows the complete imported namespace, including
        // flattened entries such as "group.value".
        let locals: Set<_> = items.iter().flat_map(crate::names).chain(params.iter().cloned()).collect();
        syms.retain(|name, _| !locals.contains(name.split('.').next().unwrap()));
        self.idx.symbols.insert(scope.clone(), syms);
        self.idx.declare(&scope, items)?;
        Ok(scope)
    }
    // Register all results before lowering any of them. A batch rule can
    // address an input through a returned alias declared later in the file.
    pub fn bind_returns(&mut self, file: &str, full: &str, b: &Binding) -> Result<()> {
        if self.exports.contains_key(&key(file, &b.names[0])) {
            return Ok(());
        }
        // Only a call in the body can be recursive. Evaluating a caller's
        // argument or a forward reference can enter the same macro again.
        let mut parent = file;
        while let Some(Expansion { caller, opened, .. }) = self.expansions.scopes.get(parent) {
            if matches!(opened, Opened::Function(name) if name == full) {
                return Err(invalid(format!("recursive fn {full}")));
            }
            parent = caller;
        }
        let Expr::Call(_, args) = b.value.producer() else {
            return Err(invalid("expected a direct fn call"));
        };
        let args = args.plain()?;
        let Item::Fn(n, params, body, result, returned) = self.idx.defs[full].clone() else { unreachable!() };
        if params.len() != args.len() {
            return Err(invalid(format!("wrong argument count for {n}")));
        }
        let scope = self.scope(split(full).0, &body, &params)?;
        let expansion =
            Expansion { caller: file.into(), opened: Opened::Function(full.into()), call: b.span };
        self.expansions.scopes.insert(scope.clone(), expansion);
        let mut assigned = Set::new();
        for (i, (kw, e)) in args.iter().enumerate() {
            let name = if kw.is_empty() { &params[i] } else { kw };
            if !params.contains(name) || !assigned.insert(name) {
                return Err(invalid("invalid fn argument"));
            }
            self.idx.check_argument(file, e)?;
            let k = if let Ref(name) = e {
                self.idx.resolve(file, name)
            } else {
                let local = self.argument(file, e, b.span);
                key(file, &local)
            };
            self.idx.symbols.get_mut(&scope).unwrap().insert(name.clone(), k);
        }
        let vals = if let Tuple(vals) = result { vals } else { vec![result] };
        if vals.len() != b.names.len() {
            return Err(invalid(format!("wrong return arity for {n}")));
        }
        for (index, (v, name)) in vals.iter().zip(&b.names).enumerate() {
            // The scope already identifies this call. Repeating the caller's
            // private name here grows every key down a tail-call chain.
            let output = format!("$return{index}");
            let local = key(&scope, &output);
            let target = key(file, name);
            if b.ty.is_some() {
                let owner = self.annotation_sites.get(&target).unwrap_or(&target).clone();
                self.annotation_sites.insert(local.clone(), owner);
            }
            let binding = Binding {
                variants: vec![],
                names: vec![output],
                value: v.clone(),
                persist: b.persist,
                ty: b.ty.clone(),
                span: returned,
            };
            self.idx.defs.insert(local.clone(), Item::Let(binding));
            self.exports.insert(target, local);
        }
        Ok(())
    }
    // A table expression passed by value belongs to the caller's scope.
    // The synthetic symbol is private and is discarded from the source map.
    // Its span is the caller statement that contains the argument.
    pub fn argument(&mut self, file: &str, value: &Expr, span: Span) -> String {
        self.scopes += 1;
        let name = format!("$arg{}", self.scopes);
        let binding = Binding {
            names: vec![name.clone()],
            variants: vec![],
            persist: PersistMode::Auto,
            ty: None,
            value: value.clone(),
            span,
        };
        self.idx.defs.insert(key(file, &name), Item::Let(binding));
        name
    }

    fn lower_body(&mut self, scope: &str, body: &[Item]) -> Result<()> {
        for (_, item) in crate::compiler::ordered([(scope, body)], self)? {
            match item {
                Item::Let(binding) => self.check_binding(scope, binding)?,
                Item::Op(n, ..) => {
                    self.operation(scope, n)?;
                }
                _ => (),
            }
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
        persist: PersistMode,
    ) -> Result<PortRef> {
        let (file, name) = split(k);
        if let Some(around) = self.expansions.enclosing_loop(file) {
            return Err(invalid(format!("loop {around} contains another loop: move the inner one out")));
        }
        let scope = self.scope(file, body, &[])?;
        let call = self.expansions.statement()?;
        self.expansions.scopes.insert(
            scope.clone(),
            Expansion { caller: file.into(), opened: Opened::Loop(name.into()), call },
        );
        let names = body
            .iter()
            .filter_map(|i| match i {
                Item::Let(b) if !matches!(&b.value, Expr::Call(f, _) if f == "secret") => {
                    Some(b.names.clone())
                }
                _ => None,
            })
            .flatten()
            .collect::<Vec<_>>();
        let mut placeholders = vec![];
        let mut origins = Set::new();
        for n in &names {
            self.exports.insert(format!("{k}.{n}"), key(&scope, n));
        }
        // Seed a feedback union from its external writers. The recursive writer is
        // evaluated against the preceding iteration, never an outer DAG edge.
        for n in &names {
            let local = key(&scope, n);
            let Item::Let(b) = self.idx.defs[&local].clone() else { unreachable!() };
            let at = placeholders.len();
            if let Some(given) = self.placeholder(k, &scope, (&local, &b.value), &names, at, &mut origins)? {
                self.map.tables.get_mut(&local).unwrap().ephemeral = !b.persist.durable();
                placeholders.push((local, b.value, given));
            }
        }
        let site_start = self.sites.len();
        // Preserve the declared order of output ports independently of the
        // order in which the body can be evaluated.
        self.lower_body(&scope, body)?;
        let mut states = vec![];
        // A state that spreads another one reads its previous rows, like any
        // other binding: keep every placeholder until all states are bound.
        let mut finished = vec![];
        for (local, value, given) in placeholders {
            let placeholder = self.map.tables.remove(&local).unwrap();
            // Compiles it, unless the body has read it already.
            self.table(&local)?;
            states.push(local.clone());
            self.settle(&local, &value, &given);
            finished.extend(self.map.tables.insert(local.clone(), placeholder).map(|table| (local, table)));
        }
        for (local, table) in finished {
            self.map.tables.insert(local, table);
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
        let named = |e: &Expr| match e {
            Ref(n) => Ok(n.clone()),
            _ => Err(invalid("expected loop return name")),
        };
        let expose = match result {
            Some(Tuple(items)) => items.iter().map(named).collect::<Result<Vec<_>>>()?,
            Some(one) => vec![named(one)?],
            None => names.clone(),
        };
        if expose.is_empty() || expose.iter().any(|n| !names.contains(n)) {
            return Err(invalid("unknown or empty loop result"));
        }
        // Seal every top-level binding in declaration order: roots, feedback
        // and stop inputs advance together (runtime.md, "Actors and loops").
        // Every executed binding is part of the loop's identity, even one that
        // is not returned, because it can fail or change the sealed state.
        let mut outputs = Map::new();
        let mut exports = Map::new();
        for (i, n) in names.iter().enumerate() {
            let t = &self.map.tables[&key(&scope, n)];
            let id = i.to_string();
            let schema: Schema = t.schema.iter().filter(|f| !t.temp.contains(&f.name)).cloned().collect();
            t.collect_origins(&mut origins, schema.iter().map(|f| f.name.as_str()));
            let columns = schema.iter().map(|f| t.columns[&f.name].clone()).collect();
            exports.insert(id.clone(), LoopExport { row: t.row.clone(), columns });
            outputs.insert(id.clone(), schema);
        }
        let mut stop_inputs = Map::new();
        let stop_cond = if let Some(expr) = until {
            let (text, ty) = self.condition(&scope, &names, expr, &mut stop_inputs, &mut origins)?;
            if ty != TypeSpec::Bool {
                return Err(invalid("until must yield one non-null boolean"));
            }
            Some(text)
        } else {
            None
        };
        let state =
            |local: &String| names.iter().position(|n| key(&scope, n) == *local).map(|i| i.to_string());
        let feedback =
            states.iter().map(state).collect::<Option<_>>().ok_or_else(|| invalid("unbound loop state"))?;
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
        let mut root = self.emit(k, node, persist)?;
        // A later call can depend on the loop boundary, never on a removed inner node.
        self.actors.exit_loop(&self.graph.nodes[&root.row.node]);
        self.own_spreads(&scope, &root.row.node);
        self.own_scalars(&scope, &root.row.node);
        root.origins = origins;
        let loop_site = self.sites.len();
        self.sites.push(Site {
            file: physical(file).into(),
            op: String::new(),
            edge: name.into(),
            node: root.row.node.clone(),
            actor: None,
            persist,
            parent: None,
            spread: None,
        });
        self.persist.table_site.insert(k.into(), loop_site);
        for (index, field) in names.iter().enumerate() {
            if !expose.contains(field) {
                continue;
            }
            let alias = format!("{k}.{field}");
            let inner_key = key(&scope, field);
            self.copy_record(&alias, &inner_key);
            let p = index.to_string();
            let mut t = port(InputRef { port: Some(p.clone()), ..root.row.clone() }, outputs[&p].clone());
            t.origins.clone_from(&root.origins);
            let inner_site = self.persist.table_site.get(&inner_key).copied();
            t.ephemeral = !persist.durable() || self.map.tables[&inner_key].ephemeral;
            self.persist.loop_exports.push((alias.clone(), loop_site, inner_site));
            if expose.len() == 1 {
                self.alias(k, &alias);
                self.copy_record(k, &alias);
                self.persist.loop_exports.push((k.into(), loop_site, inner_site));
                root = t.clone();
            }
            self.bind_table(alias, t);
        }
        Ok(root)
    }

    fn condition(
        &self,
        file: &str,
        names: &[String],
        e: &Expr,
        inputs: &mut Map<SlotKey, InputRef>,
        origins: &mut Set<String>,
    ) -> Result<(String, TypeSpec)> {
        use TypeSpec::{Bool, Float, Int, Str, Timestamp};
        match e {
            Binary(a, op, b) => {
                let (left, x) = self.condition(file, names, a, inputs, origins)?;
                let (right, y) = self.condition(file, names, b, inputs, origins)?;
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
                table.collect_origins(origins, [c]);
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
                let v = self.fold(file, e, origins, None)?;
                Ok((v.to_string(), crate::value::infer(&v)?))
            }
        }
    }
}
