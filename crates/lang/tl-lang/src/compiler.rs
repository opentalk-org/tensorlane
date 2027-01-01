use super::{
    Binding, DesiredGraph, Expr, Field, Hash, Index, InputRef, Item, Map, NodeId, OpKind, OpNode,
    PersistMode, PortRef, Result, Schema, Set, Site, SourceMap, SqlLogicalValidator, TypeSpec, codegen,
    config, invalid, key, leaf, physical, split,
};
use crate::diagnostics::Observed;
mod order;
mod settle;
pub(super) use order::ordered;

pub(crate) fn build(
    vfs: &leaf::Sources<'_>,
    cache: &mut Map<String, crate::index::Module>,
    sql: &dyn SqlLogicalValidator,
    out: &mut crate::Diagnostics,
    check: Option<&mut dyn FnMut(Observed<'_>)>,
) -> Result<tl_graph::Compilation> {
    let lint = check.is_some();
    let (modules, offsets) = crate::index::parse_diagnostics(vfs, cache, out)?;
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
    leaf::validate_in(vfs, |path, offset, error| out.error(path, offset, "source", error))?;
    out.finish_phase()?;
    let index = |out: &mut crate::Diagnostics| Index::new(vfs, &modules, &cfg, out);
    let (mut c, failed) = settle::bind(vfs, &modules, &offsets, sql, index, out, lint)?;
    vfs.ensure_current()?;
    for name in failed {
        c.map.tables.remove(&name);
    }
    for (file, syms) in &c.idx.symbols {
        if !modules.contains_key(file) {
            continue;
        }
        for (alias, k) in syms {
            let local = key(file, alias);
            let def = (split(k).0.into(), offsets.get(k).copied().unwrap_or_default());
            c.map.definitions.insert(local.clone(), def);
            if local == *k {
                continue;
            }
            if let Some(actor) = c.map.actors.get(k).cloned() {
                c.map.actors.insert(local.clone(), actor);
            }
            if let Some(t) = c.map.tables.get(k).cloned() {
                c.persist.copy_table(k, &local);
                c.map.tables.insert(local, t);
            }
        }
    }
    if let Err(error) = out.finish_phase() {
        if let Some(record) = check {
            record(Observed::Partial(Box::new(c.map)));
        }
        return Err(error);
    }
    c.tune()?;
    // Expanded function locals are available here but must never become public tables.
    if let Some(record) = check {
        record(Observed::Complete(&c.map));
    }
    c.map.bindings = c.fn_bindings();
    c.map.tables.retain(|p, _| {
        let (file, name) = split(p);
        modules.contains_key(file) && !name.starts_with('$')
    });
    crate::diagnostics::presets(&cfg, &c.graph, &c.map, vfs, out)?;
    if lint {
        crate::lint::check(vfs, &modules, &c, &offsets, out)?;
    }
    c.map.sources = c.owners;
    Ok(tl_graph::Compilation { graph: c.graph, names: c.map })
}
pub struct Compiler<'a> {
    pub idx: Index,
    pub graph: DesiredGraph,
    pub map: SourceMap,
    pub sites: Vec<Site>,
    pub rules: Vec<crate::tune::Rule>,
    pub persist: crate::tune::Persistence,
    pub batch_limits: Map<NodeId, u32>,
    pub(crate) views: Map<NodeId, Set<NodeId>>, // Per-writer views and their spreads.
    /// Calls over spreads in the loop bodies being lowered, by the body's scope.
    pub(crate) loop_spreads: Map<String, Vec<(NodeId, tl_graph::SpreadSource)>>,
    /// The same for the scalars folded into their queries.
    pub(crate) loop_scalars: Map<String, Vec<(NodeId, tl_graph::SqlScalar)>>,
    pub exports: Map<String, String>,
    // Resolve return expressions in the macro, but all annotated types in the caller.
    pub annotation_sites: Map<String, String>,
    pub active: Set<String>,
    pub sql: &'a dyn SqlLogicalValidator,
    pub scopes: usize,
    pub actors: crate::call::Actors,
    // Preserve each output's record name even when alternatives have identical schemas.
    pub records: Map<String, String>,
    // Macro names resolve in their defining file, but emitted nodes belong
    // to the caller's graph (possibly a loop body).
    pub expansions: crate::scope::Expansions,
    pub owners: Map<String, Set<NodeId>>,
    // Alignment is a property of bindings. Independent sources may share a storage hash.
    pub origins: Map<String, String>,
    pub masks: Map<String, String>,
    /// Columns of the loop states that differ from their seed, from an earlier pass.
    pub feedback: Map<String, Schema>,
    /// Whether every loop state has the columns its readers were given.
    pub settled: bool,
}
pub fn new_node(kind: OpKind, hash: Hash, schema: Schema) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        inputs: Map::new(),
        outputs: Map::from([(String::new(), schema)]),
        op_hash: hash,
        actors: vec![],
        persist: PersistMode::Auto,
        hints: Map::new(),
    }
}
pub fn port(row: InputRef, schema: Schema) -> PortRef {
    let columns = schema.iter().enumerate().map(|(i, f)| (f.name.clone(), row.at(i))).collect();
    PortRef { row, columns, schema, ..Default::default() }
}
// A public binding in a pinned project may need a store snapshot, even
// when folding its value. Private macro expressions belong to the caller.
pub(crate) fn binding_origin(site: &str) -> Option<String> {
    let (file, name) = split(site);
    (file.starts_with('@') && !file.contains('\0') && !name.starts_with('$'))
        .then(|| tl_source::mount(file).into())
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
    pub fn emit(&mut self, k: &str, mut node: OpNode, persist: PersistMode) -> Result<PortRef> {
        let schema = node.outputs.get("").cloned().unwrap_or_default();
        node.persist = persist;
        let historical = matches!(node.kind, OpKind::Input(tl_graph::InputSpec::Version { .. }));
        let id = self.graph.insert(node)?;
        self.trace(k, &id)?;
        let mut owner = self.expansions.owner(split(k).0);
        // The owner pins an archived input once for the whole plan. Any
        // enclosing loop captures that immutable result as an outer edge.
        if historical {
            owner = physical(owner);
        }
        self.owners.entry(owner.into()).or_default().insert(id.clone());
        let mut table = port(InputRef { node: id, ..Default::default() }, schema);
        table.ephemeral = !persist.durable();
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
        self.within(b.span, |c| c.lower_binding(k, b))?;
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
        } else if matches!(b.value, Expr::Loop { .. }) && b.names.len() > 1 {
            self.unpack_loop(file, b)?;
        } else {
            if b.names.len() != 1 {
                return Err(invalid("expected a tuple from fn"));
            }
            let mut t = self.source(k, source, b)?;
            if b.persist != PersistMode::Auto {
                t.ephemeral = !b.persist.durable();
            }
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
        let origin = Some((self.origin(k).into(), domain));
        let (node, origins, site_idx) = self.within(col.span, |c| c.call(&site, op, args, origin))?;
        if node.outputs.len() != col.names.len() || node.outputs.values().any(|schema| schema.len() != 1) {
            return Err(invalid(format!("wrong output count at {site}")));
        }
        let outputs = node.outputs.clone();
        let effective = self.bind_column_site(k, site_idx, col.persist);
        let r = self.within(col.span, |c| c.emit(&site, node, effective))?.row;
        let t = self.map.tables.get_mut(k).unwrap();
        for (i, n) in col.names.iter().enumerate() {
            let p = (outputs.len() > 1).then(|| i.to_string());
            let field = &outputs[p.as_deref().unwrap_or("")][0];
            if let Some(ty) = &col.ty
                && !self.idx.stored(split(k).0, ty)?.accepts(&field.ty)
            {
                return Err(invalid(format!("type mismatch at {site}")));
            }
            t.columns.insert(n.clone(), InputRef { port: p, ..r.at(0) });
            if !origins.is_empty() {
                t.column_origins.insert(n.clone(), origins.clone());
            }
            self.persist.col_site.insert((k.to_owned(), n.clone()), site_idx);
            if !col.persist.durable() {
                t.temp.insert(n.clone());
            }
            t.schema.push(Field::new(n, field.ty.clone()));
        }
        self.active.remove(&site);
        Ok(())
    }
}
