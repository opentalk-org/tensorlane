use super::*;
/// Check a project with simple SQL projections. Complex views require an
/// injected logical validator via compile_with or CompilerHook.
pub fn compile(vfs: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)> {
    compile_with(vfs, None)
}

pub struct Frontend;
impl CompilerHook for Frontend {
    fn compile(&self, vfs: &dyn Vfs, sql: &dyn SqlLogicalValidator) -> Result<(DesiredGraph, SourceMap)> {
        compile_with(vfs, Some(sql))
    }
}
pub fn compile_with(
    vfs: &dyn Vfs,
    sql: Option<&dyn SqlLogicalValidator>,
) -> Result<(DesiredGraph, SourceMap)> {
    build(&leaf::Sources::new(vfs)?, sql.into())
}
impl SourceCache {
    pub fn compile(
        &mut self,
        vfs: &dyn Vfs,
        sql: Option<&dyn SqlLogicalValidator>,
    ) -> Result<(DesiredGraph, SourceMap)> {
        self.with_sources(vfs, |sources| build(sources, sql.into()))
    }
}

/// Editor analysis can inspect provisional types before SQL validation.
pub struct Preview {
    pub graph: DesiredGraph,
    pub map: SourceMap,
}
pub fn analyze(vfs: &dyn Vfs) -> Result<Preview> {
    let (graph, map) = build(&leaf::Sources::new(vfs)?, query::Validation::Preview)?;
    Ok(Preview { graph, map })
}

fn build(vfs: &leaf::Sources<'_>, sql: query::Validation<'_>) -> Result<(DesiredGraph, SourceMap)> {
    let (modules, offsets) = parse_in(vfs)?;
    let cfg = config::read_in(vfs, &modules)?;
    for (p, s) in codegen::generate_in(vfs, &modules)? {
        if vfs.text(&p).ok() != Some(s.as_str()) {
            return Err(invalid(format!("stale {p}, run tl check --codegen")));
        }
    }
    leaf::validate_in(vfs)?;
    let idx = Index::new(vfs, &modules, &cfg)?;
    idx.check_functions()?;
    let mut c = Compiler { idx, sql, ..Default::default() };
    for (file, items) in &modules {
        for item in items {
            match item {
                Item::Let(b) => c.check_binding(file, b)?,
                Item::Op(n, ..) => {
                    c.operation(file, n)?;
                }
                _ => (),
            }
        }
    }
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
    c.tune(&modules)?;
    c.map.tables.retain(|p, _| modules.contains_key(split(p).0));
    Ok((c.graph, c.map))
}
#[derive(Default)]
pub struct Compiler<'a> {
    pub idx: Index,
    pub graph: DesiredGraph,
    pub map: SourceMap,
    pub sites: Vec<Site>,
    pub active: Set<String>,
    pub sql: query::Validation<'a>,
    pub macros: Set<String>,
    pub scopes: usize,
    pub owners: Map<String, Set<NodeId>>,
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
    fn check_binding(&mut self, file: &str, b: &Binding) -> Result<()> {
        if let Ok(v) = self.literal(file, &b.value)
            && !v.is_array()
            && !v.is_object()
        {
            if b.ty.as_ref().is_some_and(|t| !value::check(&v, t)) {
                return Err(invalid(format!("type mismatch {}", key(file, &b.names[0]))));
            }
            return Ok(());
        }
        if matches!(&b.value,Expr::Call(n,_) if n=="secret") {
            self.arg(file, &b.value, &TypeSpec::Str, "secret", &mut Args::default())?;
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
        if let Expr::Table { cols, .. } = b.value {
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
        if self.active.len() > 128 || !self.active.insert(k.into()) {
            return Err(invalid(format!("dependency cycle at {k}")));
        }
        let (file, _) = split(k);
        if let Expr::Call(n, args) = &b.value
            && let Some(Item::Fn(..)) = self.idx.defs.get(&self.idx.resolve(file, n))
        {
            self.expand(file, n, args, b)?;
        } else {
            if b.names.len() != 1 {
                return Err(invalid("expected a tuple from fn"));
            }
            let mut t = self.source(k, &b.value, b, None)?;
            if let Expr::Table { cols, .. } = &b.value {
                for col in cols {
                    if col.names.iter().any(|n| t.columns.contains_key(n)) {
                        return Err(invalid(format!("duplicate column in {k}")));
                    }
                }
            }
            t.ephemeral |= b.temp;
            self.map.tables.insert(k.into(), t);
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
            let Some(Item::Let(Binding { value: Expr::Table { cols, .. }, .. })) = item else {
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
            let node = self.call(&site, op, args, Some(domain), None)?;
            if node.outputs.len() != col.names.len() {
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
