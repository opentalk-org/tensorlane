use super::{
    ActorId, Binding, DesiredGraph, Expr, Field, Hash, Index, InputRef, Item, Map, NodeId, OpKind, OpNode,
    PersistMode, PortRef, Result, Schema, Set, SourceMap, SqlLogicalValidator, TypeSpec, codegen, config,
    invalid, key, leaf, split,
};
mod order;
pub(super) use order::ordered;

pub(crate) fn build(
    vfs: &leaf::Sources<'_>,
    sql: &dyn SqlLogicalValidator,
    out: &mut crate::Diagnostics,
    check: Option<&mut dyn FnMut(&SourceMap)>,
    proposal: bool,
) -> Result<tl_graph::Compilation> {
    let lint = check.is_some();
    let (modules, offsets) = crate::index::parse_diagnostics(vfs, out)?;
    vfs.ensure_current()?;
    let cfg = config::read_in(vfs, &modules)?;
    vfs.ensure_current()?;
    let mut verified = Set::new();
    for (p, s) in codegen::generate_in(vfs, &modules)? {
        if vfs.text(&p).ok() != Some(s.as_str()) {
            out.error(&p, 0, "stale-types", invalid(format!("stale {p}, run tl check --codegen")));
        } else {
            verified.insert(p);
        }
    }
    out.finish_phase()?;
    vfs.verified_outputs(verified)?;
    leaf::validate_in(vfs, out)?;
    let idx = Index::new(vfs, &modules, &cfg, out)?;
    idx.check_functions()?;
    let mut c = Compiler {
        idx,
        sql,
        proposal,
        graph: DesiredGraph::default(),
        map: SourceMap::default(),
        sites: Vec::new(),
        rules: Vec::new(),
        batch_limits: Map::new(),
        exports: Map::new(),
        annotation_sites: Map::new(),
        active: Set::new(),
        scopes: 0,
        actors: Default::default(),
        records: Map::new(),
        expansions: Map::new(),
        owners: Map::new(),
        origins: Map::new(),
        masks: Map::new(),
    };
    c.rules = c.tune_rules(&modules)?;
    // Declare external roots before resolving forward and cross-file references.
    for (file, items) in &modules {
        for item in *items {
            if let Item::External(name, schema) = item
                && let Err(e) = c.external(file, name, schema)
            {
                out.error(file, offsets.get(&key(file, name)).copied().unwrap_or(0), "schema", e);
            }
        }
    }
    out.finish_phase()?;
    for (file, item) in ordered(modules.iter().map(|(f, items)| (f.as_str(), *items)), &c)? {
        vfs.ensure_current()?;
        let (name, result) = match item {
            Item::Let(b) => (&b.names[0], c.check_binding(file, b)),
            Item::Op(n, ..) => (n, c.operation(file, n).map(|_| ())),
            _ => continue,
        };
        if let Err(error) = result {
            if !lint {
                return Err(error);
            }
            let site = key(file, name);
            out.error(file, offsets.get(&site).copied().unwrap_or_default(), "binding", error);
            // Failed recursion must not cause spurious cycles at later roots.
            c.active.clear();
        }
    }
    out.finish_phase()?;
    vfs.ensure_current()?;
    for (file, syms) in &c.idx.symbols {
        if !modules.contains_key(file) {
            continue;
        }
        for (alias, k) in syms {
            let local = key(file, alias);
            let def = (split(k).0.into(), offsets.get(k).copied().unwrap_or_default());
            c.map.definitions.insert(local.clone(), def);
            if local != *k
                && let Some(actor) = c.map.actors.get(k).cloned()
            {
                c.map.actors.insert(local.clone(), actor);
            }
            if local != *k
                && let Some(t) = c.map.tables.get(k).cloned()
            {
                c.map.tables.insert(local, t);
            }
        }
    }
    c.tune()?;
    // Expanded function locals are available here but must never become public tables.
    if let Some(record) = check {
        record(&c.map);
    }
    c.map.tables.retain(|p, _| {
        let (file, name) = split(p);
        modules.contains_key(file) && !name.starts_with('$')
    });
    crate::diagnostics::presets(&cfg, &c.map, vfs, out)?;
    if lint {
        crate::lint::check(vfs, &modules, &c, &offsets, out)?;
    }
    Ok(tl_graph::Compilation { graph: c.graph, names: c.map })
}
pub struct Compiler<'a> {
    pub idx: Index,
    pub graph: DesiredGraph,
    pub map: SourceMap,
    pub sites: Vec<Site>,
    pub rules: Vec<crate::tune::Rule>,
    pub batch_limits: Map<NodeId, u32>,
    pub exports: Map<String, String>,
    // Return expressions use the macro's namespace. Their result types,
    // including nested element types, are written in the caller's namespace.
    pub annotation_sites: Map<String, String>,
    pub active: Set<String>,
    pub sql: &'a dyn SqlLogicalValidator,
    pub proposal: bool,
    pub scopes: usize,
    pub actors: crate::call::Actors,
    // Structurally equal records can denote different alternatives. Keep
    // producer types by logical output, separate from row alignment.
    pub records: Map<String, String>,
    // Macro names resolve in their defining file, but emitted nodes belong
    // to the caller's graph (possibly a loop body).
    pub expansions: Map<String, (String, Option<String>)>,
    pub owners: Map<String, Set<NodeId>>,
    // Alignment is a property of bindings. Independent sources may share a storage hash.
    pub origins: Map<String, String>,
    pub masks: Map<String, String>,
}
pub struct Site {
    pub file: String,
    pub op: String,
    pub edge: String,
    pub node: NodeId,
    pub actor: Option<ActorId>,
}
pub fn new_node(kind: OpKind, hash: Hash, schema: Schema) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        inputs: Map::new(),
        outputs: Map::from([(String::new(), schema)]),
        op_hash: hash,
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}
pub fn port(row: InputRef, schema: Schema) -> PortRef {
    let columns = schema.iter().enumerate().map(|(i, f)| (f.name.clone(), row.at(i))).collect();
    PortRef { row, columns, schema, ..Default::default() }
}
pub fn physical(file: &str) -> &str {
    file.split('\0').next().unwrap()
}
// A public binding in a pinned project may need a store snapshot, even
// when folding its value. Private macro expressions belong to the caller.
pub(crate) fn binding_origin(site: &str) -> Option<String> {
    let (file, name) = split(site);
    (file.starts_with('@') && !file.contains('\0') && !name.starts_with('$')).then(|| leaf::root(file).into())
}

impl Compiler<'_> {
    pub fn bind_table(&mut self, site: String, mut table: PortRef) {
        if let Some(origin) = binding_origin(&site) {
            table.origins.insert(origin);
        }
        self.map.tables.insert(site, table);
    }

    pub fn origin<'a>(&'a self, table: &'a str) -> &'a str {
        self.origins.get(table).map(String::as_str).unwrap_or(table)
    }

    pub fn alias(&mut self, table: &str, parent: &str) {
        self.origins.insert(table.into(), self.origin(parent).into());
    }

    pub fn copy_record(&mut self, table: &str, parent: &str) {
        if let Some(record) = self.records.get(parent).cloned() {
            self.records.insert(table.into(), record);
        }
    }

    pub fn check_binding(&mut self, file: &str, b: &Binding) -> Result<()> {
        if matches!(&b.value,Expr::Call(n,_) if n=="secret") {
            if b.names.len() != 1 || b.ty.as_ref().is_some_and(|ty| !ty.accepts(&TypeSpec::Str)) {
                return Err(invalid(format!(
                    "{} expects a single string for secret",
                    key(physical(file), &b.names[0])
                )));
            }
            self.constant(file, &b.value, &TypeSpec::Str, &mut Set::new())?;
            return Ok(());
        }
        for name in &b.names {
            let site = key(file, name);
            self.table(&site).map_err(|e| {
                // Private arguments and returns already have a caller frame.
                if name.starts_with('$') { e } else { e.context(&key(physical(file), name)) }
            })?;
        }
        Ok(())
    }
    pub fn emit(&mut self, k: &str, mut node: OpNode, temp: bool) -> Result<PortRef> {
        let schema = node.outputs.get("").cloned().unwrap_or_default();
        if temp {
            node.persist = PersistMode::Ephemeral;
        }
        let historical = matches!(node.kind, OpKind::Input(tl_graph::InputSpec::Version { .. }));
        let id = self.graph.insert(node)?;
        let (file, _) = split(k);
        let mut owner = file;
        while let Some((parent, Some(_))) = self.expansions.get(owner) {
            owner = parent;
        }
        // The owner pins an archived input once for the whole plan. Any
        // enclosing loop captures that immutable result as an outer edge.
        if historical {
            owner = physical(owner);
        }
        self.owners.entry(owner.into()).or_default().insert(id.clone());
        let mut table = port(InputRef { node: id, ..Default::default() }, schema);
        table.ephemeral = temp;
        Ok(table)
    }
    pub fn table(&mut self, k: &str) -> Result<&PortRef> {
        if self.active.contains(k) || self.active.len() > 128 {
            return Err(invalid(format!("dependency cycle at {k}")));
        }
        let Some(Item::Let(b)) = self.idx.defs.get(k).cloned() else {
            if !self.map.tables.contains_key(k)
                && let Some((parent, _)) = k.rsplit_once('.')
                && self.idx.defs.contains_key(parent)
            {
                self.table(parent)?;
            }
            return self.map.tables.get(k).ok_or_else(|| invalid(format!("undefined table {k}")));
        };
        self.base(k, &b)?;
        self.finish_columns(k, &b.value)?;
        Ok(&self.map.tables[k])
    }
    pub(super) fn finish_columns(&mut self, k: &str, value: &Expr) -> Result<()> {
        if let Expr::Extend { cols, .. } = value {
            for (table, col) in order::columns(self, k, cols, None)? {
                self.attach(&table, &col)?;
            }
            // Evaluation can visit a forward dependency before its reader.
            // User-visible fields keep declaration order.
            let order: Map<_, _> =
                cols.iter().flat_map(|col| &col.names).enumerate().map(|(i, name)| (name, i)).collect();
            let schema = &mut self.map.tables.get_mut(k).unwrap().schema;
            let base = schema.len() - order.len();
            schema[base..].sort_by_key(|field| order[&field.name]);
        }
        Ok(())
    }
    pub(super) fn base(&mut self, k: &str, b: &Binding) -> Result<()> {
        if self.map.tables.contains_key(k) {
            return Ok(());
        }
        if b.names.iter().any(|name| self.active.contains(&key(split(k).0, name))) {
            return Err(invalid(format!("dependency cycle at {k}")));
        }
        if self.active.len() > 128 || !self.active.insert(k.into()) {
            return Err(invalid(format!("dependency cycle at {k}")));
        }
        self.lower_binding(k, b)?;
        self.active.remove(k);
        Ok(())
    }
    pub(super) fn lower_binding(&mut self, k: &str, b: &Binding) -> Result<()> {
        let (file, _) = split(k);
        let source = b.value.source();
        if let Expr::Call(n, _) = source
            && let full = self.idx.resolve(file, n)
            && let Some(Item::Fn(..)) = self.idx.defs.get(&full)
        {
            self.expand(file, &full, b)?;
        } else if let Expr::Call(op, args) = source
            && b.names.len() > 1
        {
            self.bind_outputs(file, op, args, b)?;
        } else {
            if b.names.len() != 1 {
                return Err(invalid("expected a tuple from fn"));
            }
            let mut t = self.source(k, source, b)?;
            t.ephemeral |= b.temp;
            self.bind_table(k.into(), t);
        }
        self.check_extension(k, b)
    }
    pub(super) fn check_extension(&self, k: &str, b: &Binding) -> Result<()> {
        if let Expr::Extend { cols, .. } = &b.value {
            let t = &self.map.tables[k];
            if b.names.len() != 1 || (t.row.port.is_none() && self.graph.nodes[&t.row.node].outputs.len() > 1)
            {
                return Err(invalid("extend requires a single table. Bind each output before extending it"));
            }
            for name in cols.iter().flat_map(|c| &c.names) {
                if t.columns.contains_key(name) {
                    return Err(invalid(format!("duplicate column {k}.{name}")));
                }
            }
        }
        Ok(())
    }
    pub fn column(&mut self, k: &str, name: &str) -> Result<(InputRef, TypeSpec, InputRef)> {
        if !self.map.tables.contains_key(k) {
            if let Some(Item::Let(b)) = self.idx.defs.get(k).cloned() {
                self.base(k, &b)?;
            } else {
                self.table(k)?;
            }
        }
        if !self.map.tables[k].columns.contains_key(name) {
            let Some(Item::Let(Binding { value: Expr::Extend { cols, .. }, .. })) = self.idx.defs.get(k)
            else {
                return Err(invalid(format!("undefined column {k}.{name}")));
            };
            for (table, col) in order::columns(self, k, cols, Some(name))? {
                self.attach(&table, &col)?;
            }
        }
        let t = &self.map.tables[k];
        let ty = t.schema.iter().find(|f| f.name == name).unwrap().ty.clone();
        Ok((t.columns[name].clone(), ty, t.row.clone()))
    }
    fn attach(&mut self, k: &str, col: &Binding) -> Result<()> {
        if !self.map.tables.contains_key(k) {
            let Some(Item::Let(binding)) = self.idx.defs.get(k).cloned() else {
                return Err(invalid(format!("undefined extension {k}")));
            };
            self.base(k, &binding)?;
        }
        if self.map.tables[k].columns.contains_key(&col.names[0]) {
            return Ok(());
        }
        let site = format!("{k}.{}", col.names[0]);
        if self.active.len() > 128 || !self.active.insert(site.clone()) {
            return Err(invalid(format!("column cycle at {site}")));
        }
        let domain = self.map.tables[k].row.clone();
        let Expr::Call(op, args) = &col.value else {
            return Err(invalid(format!("expected op call at {site}")));
        };
        let (node, origins) = self.call(&site, op, args, Some((self.origin(k).into(), domain)))?;
        if node.outputs.len() != col.names.len() || node.outputs.values().any(|schema| schema.len() != 1) {
            return Err(invalid(format!("wrong output count at {site}")));
        }
        let outputs = node.outputs.clone();
        let r = self.emit(&site, node, col.temp || self.map.tables[k].ephemeral)?.row;
        let t = self.map.tables.get_mut(k).unwrap();
        for (i, n) in col.names.iter().enumerate() {
            let p = (outputs.len() > 1).then(|| i.to_string());
            let field = &outputs[p.as_deref().unwrap_or("")][0];
            if col.ty.as_ref().is_some_and(|ty| !ty.accepts(&field.ty)) {
                return Err(invalid(format!("type mismatch at {site}")));
            }
            t.columns.insert(n.clone(), InputRef { port: p, ..r.at(0) });
            if !origins.is_empty() {
                t.column_origins.insert(n.clone(), origins.clone());
            }
            if col.temp {
                t.temp.insert(n.clone());
            }
            t.schema.push(Field::new(n, field.ty.clone()));
        }
        self.active.remove(&site);
        Ok(())
    }
}
