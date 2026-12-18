use super::{
    ActorId, Binding, DesiredGraph, Expr, Field, Hash, Index, InputRef, Item, Map, NodeId, OpKind, OpNode,
    PersistMode, PortRef, Result, Schema, Set, SourceMap, SqlLogicalValidator, TypeSpec, codegen, config,
    invalid, key, leaf, split,
};
pub(crate) fn build(
    vfs: &leaf::Sources<'_>,
    sql: &dyn SqlLogicalValidator,
    out: &mut crate::Diagnostics,
    lint: bool,
) -> Result<tl_graph::Compilation> {
    let (modules, offsets) = crate::index::parse_diagnostics(vfs, out)?;
    vfs.ensure_current()?;
    let cfg = config::read_in(vfs, &modules)?;
    vfs.ensure_current()?;
    for (p, s) in codegen::generate_in(vfs, &modules)? {
        if vfs.text(&p).ok() != Some(s.as_str()) {
            out.error(&p, 0, "stale-types", invalid(format!("stale {p}, run tl check --codegen")));
        }
    }
    out.finish_phase()?;
    leaf::validate_in(vfs, out)?;
    let idx = Index::new(vfs, &modules, &cfg, out)?;
    idx.check_functions()?;
    let mut c = Compiler {
        idx,
        sql,
        graph: DesiredGraph::default(),
        map: SourceMap::default(),
        sites: Vec::new(),
        rules: Vec::new(),
        batch_limits: Map::new(),
        exports: Map::new(),
        active: Set::new(),
        macros: Set::new(),
        scopes: 0,
        owners: Map::new(),
        origins: Map::new(),
        masks: Map::new(),
    };
    c.rules = c.tune_rules(&modules)?;
    // Declare external roots before resolving forward and cross-file references.
    for (file, items) in &modules {
        for item in items {
            if let Item::External(name, schema) = item
                && let Err(e) = c.external(file, name, schema)
            {
                out.error(file, offsets.get(&key(file, name)).copied().unwrap_or(0), "schema", e);
            }
        }
    }
    out.finish_phase()?;
    for (file, items) in &modules {
        for item in items {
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
                c.macros.clear();
            }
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
                && let Some(t) = c.map.tables.get(k).cloned()
            {
                c.map.tables.insert(local, t);
            }
        }
    }
    c.tune()?;
    c.map.tables.retain(|p, _| modules.contains_key(split(p).0));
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
    pub active: Set<String>,
    pub sql: &'a dyn SqlLogicalValidator,
    pub macros: Set<String>,
    pub scopes: usize,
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
impl Compiler<'_> {
    pub fn origin<'a>(&'a self, table: &'a str) -> &'a str {
        self.origins.get(table).map(String::as_str).unwrap_or(table)
    }

    pub fn alias(&mut self, table: &str, parent: &str) {
        self.origins.insert(table.into(), self.origin(parent).into());
    }

    fn check_binding(&mut self, file: &str, b: &Binding) -> Result<()> {
        if matches!(&b.value,Expr::Call(n,_) if n=="secret") {
            self.constant(file, &b.value, &TypeSpec::Str)?;
            return Ok(());
        }
        for name in &b.names {
            let site = key(file, name);
            self.table(&site).map_err(|e| e.context(&site))?;
        }
        Ok(())
    }
    pub fn emit(&mut self, k: &str, mut node: OpNode, temp: bool) -> Result<PortRef> {
        let schema = node.outputs.get("").cloned().unwrap_or_default();
        if temp {
            node.persist = PersistMode::Ephemeral;
        }
        let id = self.graph.insert(node)?;
        let (file, _) = split(k);
        self.owners.entry(file.into()).or_default().insert(id.clone());
        let mut table = port(InputRef { node: id, ..Default::default() }, schema);
        table.ephemeral = temp;
        Ok(table)
    }
    pub fn table(&mut self, k: &str) -> Result<PortRef> {
        if self.active.contains(k) || self.active.len() > 128 {
            return Err(invalid(format!("dependency cycle at {k}")));
        }
        let Some(Item::Let(b)) = self.idx.defs.get(k).cloned() else {
            if let Some(t) = self.map.tables.get(k) {
                return Ok(t.clone());
            }
            if let Some((parent, _)) = k.rsplit_once('.')
                && self.idx.defs.contains_key(parent)
            {
                self.table(parent)?;
                if let Some(t) = self.map.tables.get(k) {
                    return Ok(t.clone());
                }
            }
            return Err(invalid(format!("undefined table {k}")));
        };
        self.base(k, &b)?;
        if let Expr::Extend { cols, .. } = b.value {
            for col in cols {
                self.column(k, &col.names[0])?;
            }
        }
        Ok(self.map.tables[k].clone())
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
        let (file, _) = split(k);
        let source = b.value.source();
        if let Expr::Call(n, _) = source
            && let full = self.idx.resolve(file, n)
            && let Some(Item::Fn(..)) = self.idx.defs.get(&full)
        {
            if !b.variants.is_empty() {
                return Err(invalid("typed alternatives require a record union result"));
            }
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
            self.map.tables.insert(k.into(), t);
        }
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
        self.active.remove(k);
        Ok(())
    }
    pub fn column(&mut self, k: &str, name: &str) -> Result<(InputRef, TypeSpec, InputRef)> {
        let item = self.idx.defs.get(k).cloned();
        if let Some(Item::Let(b)) = &item {
            self.base(k, b)?;
        } else {
            self.table(k)?;
        }
        if !self.map.tables[k].columns.contains_key(name) {
            let Some(Item::Let(Binding { value: Expr::Extend { cols, .. }, .. })) = item else {
                return Err(invalid(format!("undefined column {k}.{name}")));
            };
            let col = cols
                .iter()
                .find(|c| c.names.iter().any(|n| n == name))
                .ok_or_else(|| invalid(format!("undefined column {k}.{name}")))?;
            let site = format!("{k}.{}", col.names[0]);
            if self.active.len() > 128 || !self.active.insert(site.clone()) {
                return Err(invalid(format!("column cycle at {site}")));
            }
            let domain = self.map.tables[k].row.clone();
            let Expr::Call(op, args) = &col.value else {
                return Err(invalid(format!("expected op call at {site}")));
            };
            let node = self.call(&site, op, args, Some((self.origin(k).into(), domain)))?;
            if node.outputs.len() != col.names.len() || node.outputs.values().any(|schema| schema.len() != 1)
            {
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
                t.columns.insert(n.clone(), InputRef { port: p, ..r.clone() });
                if col.temp {
                    t.temp.insert(n.clone());
                }
                t.schema.push(Field::new(n, field.ty.clone()));
            }
            self.active.remove(&site);
        }
        let t = &self.map.tables[k];
        let ty = t.schema.iter().find(|f| f.name == name).unwrap().ty.clone();
        Ok((t.columns[name].clone(), ty, t.row.clone()))
    }
}
