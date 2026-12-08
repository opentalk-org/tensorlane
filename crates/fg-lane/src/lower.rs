//! Lowers a checked `.tlane`/`.trun` project into `fg_logic::ir::GraphSpec`.

use crate::ast::{Arg, ColDef, Expr, Item, Pattern, TableBlock, Tier};
use crate::check::CheckReport;
use crate::dag::{const_param, field_chain, root_ident, stream_param, whole_row_param};
use crate::deploy::{
    RunCtx, bind_args_with_sig, build_op_spec, collect_deploy_config, lower_runs_into, proj_field_node,
};
use crate::names::{BindingOrigin, default_namespace, qualify_table, resolve_project};
use crate::plan::*;
use crate::resolve::Resolved;
use crate::tvar::{TableSeed, TvarBindings, eval_str_with, expr_to_json_with};
use fg_logic::ir::{Exec, Name, Node, OpSpec, Param, Store, Target};
use fg_model::ids::{Domain, Key};
use fg_model::rpc::TableOptions;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

pub use crate::plan::{Lowered, PlanEntry, PlanReport, PlanStatus, RunSpec, TableInit, plan_diff};

#[derive(Default)]
struct State {
    vars: TvarBindings,
    tunes: HashMap<String, Exec>,
    storage: HashMap<String, TableOptions>,
    cache_overrides: HashMap<String, bool>,
    eph_bind: HashMap<String, String>,
    eph_col: HashMap<(String, String), String>,
    const_binds: HashMap<String, Expr>,
    op_decls: HashMap<String, (String, BTreeMap<String, Param>)>,
    defined_cols: HashMap<String, BTreeSet<String>>,
    writers_by_src: HashMap<String, Vec<String>>,
    multi_tables: BTreeSet<String>,
    group: Option<String>,
    out: Lowered,
}

pub fn lower(resolved: &Resolved, report: &CheckReport) -> Lowered {
    lower_with_project(resolved, report, &TvarBindings::default(), None)
}
pub fn lower_with_vars(resolved: &Resolved, report: &CheckReport, extra_vars: &TvarBindings) -> Lowered {
    lower_with_project(resolved, report, extra_vars, None)
}
pub fn lower_with_project(
    resolved: &Resolved,
    report: &CheckReport,
    extra_vars: &TvarBindings,
    project_override: Option<&str>,
) -> Lowered {
    let base_dir =
        resolved.entry.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")).to_path_buf();
    let mut st = State { vars: resolved.vars.clone(), ..Default::default() };
    st.vars.merge(extra_vars.clone());
    st.const_binds.extend(st.vars.scalars.iter().map(|(k, v)| (k.clone(), v.clone())));
    collect_deploy_config(
        &base_dir,
        &resolved.items,
        report,
        &st.vars.scalars,
        &mut st.tunes,
        &mut st.storage,
        &mut st.cache_overrides,
        &mut st.out,
    );
    let project = resolve_project(st.out.project.as_deref(), project_override, &resolved.entry);
    let origins: HashMap<String, BindingOrigin> = resolved.origins.iter().cloned().collect();
    let mut ctx =
        Lowerer { base_dir, report, project, origins, default_ns: default_namespace(&resolved.entry), st };
    crate::names::prepopulate_global_names(
        &resolved.items,
        report,
        &ctx.project,
        &ctx.default_ns,
        &ctx.origins,
        &mut ctx.st.eph_bind,
        &mut ctx.st.out.table_names,
    );
    ctx.lower_items(&resolved.items);
    let State { eph_bind, eph_col, writers_by_src, multi_tables, vars, mut out, .. } = ctx.st;
    let rctx = RunCtx {
        report,
        eph_bind: &eph_bind,
        eph_col: &eph_col,
        writers_by_src: &writers_by_src,
        multi_tables: &multi_tables,
        vars: &vars.scalars,
    };
    lower_runs_into(&resolved.items, &rctx, &mut out);
    crate::deploy::fill_default_worker(&mut out);
    for (k, seed) in vars.tables {
        out.seeds.insert(out.table_names.get(&k).cloned().unwrap_or(k), seed);
    }
    for (name, node) in &out.graph.nodes {
        let (Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) = node else {
            continue;
        };
        let node_name = match name {
            Name::Column { table, column } => format!("{table}.{column}"),
            Name::Rows(t) | Name::Value(t) => t.clone(),
            _ => continue,
        };
        let edge_hash = Key::derive(Domain::Edge, &[node_name.as_bytes(), &op.op_key.0]);
        out.edge_hashes.insert(node_name, edge_hash);
    }
    out
}
struct Lowerer<'a> {
    base_dir: PathBuf,
    report: &'a CheckReport,
    project: String,
    origins: HashMap<String, BindingOrigin>,
    default_ns: String,
    st: State,
}

impl Lowerer<'_> {
    fn emit(&mut self, n: Name, node: Node, tgt: Option<Target>) {
        self.st.out.graph.nodes.insert(n.clone(), node);
        if let Some(t) = tgt {
            self.st.out.graph.targets.insert(t);
        }
        if let Some(g) = &self.st.group {
            self.st.out.graph.groups.entry(g.clone()).or_default().insert(n);
        }
    }
    fn lower_items(&mut self, items: &[Item]) {
        for item in items {
            match item {
                Item::OpDecl { name, value, .. } => self.lower_op_decl(name, value, false),
                Item::ActorDecl { name, value, .. } => self.lower_op_decl(name, value, true),
                Item::Let { pat, tier, value, .. } => self.lower_let(pat, *tier, value),
                _ => {}
            }
        }
    }
    fn lower_op_decl(&mut self, name: &str, value: &Expr, is_actor: bool) {
        let (cname, args) = match value {
            Expr::Call { callee, args, .. } => (callee_name(callee).unwrap_or(name), args.as_slice()),
            Expr::Ident(n, _) => (n.as_str(), &[][..]),
            _ => (name, &[][..]),
        };
        let (params, constants) = self.bind_init_params(cname, args);
        self.st.op_decls.insert(name.into(), (cname.into(), params.clone()));
        if is_actor {
            let op = self.make_op(cname, args);
            self.emit(Name::Actor(name.into()), Node::Actor { op, params, constants }, None);
        }
    }
    fn lower_let(&mut self, pat: &Pattern, tier: Tier, value: &Expr) {
        let logical = pat.bound_names()[0].to_string();
        if let Expr::Ident(src, _) = value {
            if let Some(c) = self.st.const_binds.get(src).cloned() {
                self.st.const_binds.insert(logical, c);
            } else {
                let target = self.resolve_bind(src);
                self.st.eph_bind.insert(logical.clone(), target.clone());
                if self.st.out.table_names.contains_key(src) {
                    self.st.out.table_names.insert(logical, target);
                }
            }
            return;
        }
        if is_const_binding(value) {
            self.st.const_binds.insert(logical, value.clone());
            return;
        }
        let is_table_like = matches!(value, Expr::TableBlock(..) | Expr::Sql { .. })
            || self.report.tables.contains_key(&logical)
            || self.report.views.contains(&logical)
            || self.report.splits.contains(&logical);
        let actual = if tier == Tier::Ephemeral
            && !matches!(value, Expr::Loop { .. } | Expr::Actor { .. } | Expr::Sql { .. })
        {
            let h = short_hash(&format!("let:{logical}"));
            self.st.eph_bind.insert(logical.clone(), h.clone());
            h
        } else if is_table_like {
            let (ns, raw) =
                self.origins.get(&logical).map_or((self.default_ns.as_str(), logical.as_str()), |o| {
                    (o.namespace.as_str(), o.raw_name.as_str())
                });
            let g = qualify_table(&self.project, ns, raw);
            self.st.eph_bind.insert(logical.clone(), g.clone());
            self.st.out.table_names.insert(logical.clone(), g.clone());
            g
        } else {
            logical.clone()
        };
        let stored = tier.is_stored();
        match value {
            Expr::TableBlock(tb, _) => self.lower_table(&logical, &actual, tier, tb),
            Expr::Sql { params, parts, .. } => {
                let node = Node::View {
                    sql: render_sql(parts, |n| self.resolve_bind(n)),
                    params: sql_params_json(params, &self.st.vars.scalars),
                };
                self.emit(Name::View(actual.clone()), node, stored.then_some(Target::Table(actual)));
            }
            Expr::Actor { callee, args, .. } => {
                let cname = callee_name(callee).unwrap_or(&actual);
                let (params, constants) = self.bind_init_params(cname, args);
                let op = self.make_op(cname, args);
                self.st.op_decls.insert(actual.clone(), (cname.into(), params.clone()));
                self.emit(Name::Actor(actual), Node::Actor { op, params, constants }, None);
            }
            Expr::Loop { body, .. } => {
                let prev = self.st.group.replace(logical);
                self.lower_items(body);
                self.st.group = prev;
            }
            Expr::Call { callee, args, .. } => {
                let cname = callee_name(callee).unwrap_or(&actual);
                let over = self.find_over_table(args);
                let (params, constants) = self.bind_params(cname, args, over.as_deref());
                let op = self.make_op(cname, args);
                if self.report.splits.contains(&logical) {
                    let by = find_stream_by(args, &self.st.vars.scalars);
                    let id_field = find_arg(args, "key")
                        .and_then(|a| eval_str_with(&a.value, &self.st.vars.scalars))
                        .unwrap_or_else(|| "id".into());
                    let tgt = stored.then(|| Target::Table(actual.clone()));
                    self.emit(
                        Name::Rows(actual),
                        Node::Rows { op, params, constants, over, id_field, by },
                        tgt,
                    );
                } else {
                    let tgt = stored.then(|| Target::Value(actual.clone()));
                    self.emit(Name::Value(actual), Node::Value { op, params, constants }, tgt);
                }
            }
            Expr::Field { base, field, .. } if field == "return" => {
                if let Expr::Ident(src, _) = base.as_ref() {
                    let pr = Param::Result { table: self.resolve_bind(src), fields: vec![] };
                    let op = OpSpec::new("_result", Key::default(), "builtin", "result");
                    let node = Node::Value {
                        op,
                        params: BTreeMap::from([("in".into(), pr)]),
                        constants: Key::default(),
                    };
                    self.emit(Name::Value(actual.clone()), node, stored.then_some(Target::Value(actual)));
                }
            }
            _ => {}
        }
    }

    fn lower_table(&mut self, logical: &str, table: &str, tier: Tier, tb: &TableBlock) {
        let mut opts = self.st.storage.get(logical).cloned().unwrap_or_default();
        if tier == Tier::DiskCached && opts.disk_cache.is_none() {
            opts.disk_cache = Some(true);
        }
        if tb.sources.is_empty() {
            opts.create_only = true;
            self.st.out.table_options.insert(table.into(), opts.clone());
            let fields = tb.fields.iter().map(|f| (f.name.clone(), fmt_type(&f.ty))).collect();
            let inline_rows: Vec<_> =
                tb.inline_rows.iter().map(|r| expr_to_json_with(r, &self.st.vars.scalars)).collect();
            if !inline_rows.is_empty() {
                self.st.out.seeds.insert(table.into(), TableSeed::Inline(inline_rows.clone()));
            }
            self.st.out.tables.push(TableInit {
                name: table.into(),
                fields,
                literal_rows: inline_rows.clone(),
                inline_rows,
                options: opts,
            });
        } else {
            self.st.out.table_options.insert(table.into(), opts.clone());
            let multi = tb.sources.len() > 1;
            if multi {
                self.st.multi_tables.insert(table.into());
            }
            for (idx, src) in tb.sources.iter().enumerate() {
                match &src.expr {
                    Expr::Ident(s, _) => self.emit_writer(table, s),
                    Expr::Field { .. } if let Some(p) = expr_path(&src.expr) => self.emit_writer(table, &p),
                    Expr::VersionAt { base, tag, .. } => {
                        if let Some(b) = expr_path(base) {
                            let resolved = self.resolve_bind(&b);
                            self.st.writers_by_src.entry(b).or_default().push(table.into());
                            self.emit(
                                Name::Writer { table: table.into(), source: format!("{resolved}@{tag}") },
                                Node::Writer { column: None, rank: None },
                                None,
                            );
                        }
                    }
                    Expr::Index { base, index, .. } => {
                        if let Expr::Ident(s, _) = base.as_ref() {
                            match typed_split_view(table, &self.resolve_bind(s), index, self.report) {
                                Some((v, sql)) => {
                                    self.emit(
                                        Name::View(v.clone()),
                                        Node::View { sql, params: "{}".into() },
                                        None,
                                    );
                                    let wn = Name::Writer { table: table.into(), source: v };
                                    self.emit(wn, Node::Writer { column: None, rank: None }, None);
                                }
                                None => self.emit_writer(table, s),
                            }
                        }
                    }
                    Expr::List(xs, _) => self.st.out.tables.push(TableInit {
                        name: table.into(),
                        fields: vec![],
                        literal_rows: xs
                            .iter()
                            .map(|x| expr_to_json_with(x, &self.st.vars.scalars))
                            .collect(),
                        inline_rows: vec![],
                        options: opts.clone(),
                    }),
                    Expr::Sql { params, parts, .. } => {
                        let sql = render_sql(parts, |n| self.resolve_bind(n));
                        let params = sql_params_json(params, &self.st.vars.scalars);
                        self.emit(Name::View(table.into()), Node::View { sql, params }, None);
                    }
                    Expr::Call { callee, args, .. } => {
                        let (cname, over) = (callee_name(callee).unwrap_or("op"), self.find_over_table(args));
                        let (params, constants) = self.bind_params(cname, args, over.as_deref());
                        let key_expr = src.key.as_ref().or_else(|| find_arg(args, "key").map(|a| &a.value));
                        let id_field = key_expr.map_or_else(
                            || "id".into(),
                            |k| eval_str_with(k, &self.st.vars.scalars).unwrap_or_default(),
                        );
                        let rname =
                            if multi { short_hash(&format!("{table}:w{idx}:{cname}")) } else { table.into() };
                        let (op, by) =
                            (self.make_op(cname, args), find_stream_by(args, &self.st.vars.scalars));
                        self.emit(
                            Name::Rows(rname.clone()),
                            Node::Rows { op, params, constants, over, id_field, by },
                            None,
                        );
                        if multi {
                            self.emit(
                                Name::Writer { table: table.into(), source: rname },
                                Node::Writer { column: None, rank: None },
                                None,
                            );
                        }
                    }
                    _ => {}
                }
            }
            if tier.is_stored() && self.st.cache_overrides.get(logical) != Some(&false) {
                self.st.out.graph.targets.insert(Target::Table(table.into()));
            }
        }
        let col_defs: BTreeSet<&str> = tb.columns.iter().flat_map(|c| c.pat.bound_names()).collect();
        let base = self.report.tables.get(logical).map_or_default(|t| {
            t.columns
                .keys()
                .filter(|c| !c.starts_with('_') && !col_defs.contains(c.as_str()))
                .cloned()
                .collect()
        });
        self.st.defined_cols.insert(logical.into(), base);
        tb.columns.iter().for_each(|col| self.lower_col(logical, table, col));
    }
    fn emit_writer(&mut self, table: &str, s: &str) {
        self.st.writers_by_src.entry(s.into()).or_default().push(table.into());
        self.emit(
            Name::Writer { table: table.into(), source: self.resolve_bind(s) },
            Node::Writer { column: None, rank: None },
            None,
        );
    }
    fn col_store_and_target(&self, logical: &str, col_name: &str, tier: Tier) -> (Store, bool) {
        let ov = self
            .st
            .cache_overrides
            .get(&format!("{logical}.{col_name}"))
            .or_else(|| self.st.cache_overrides.get(logical))
            .copied();
        let store = if ov.unwrap_or_else(|| tier.is_cached()) { Store::Stored } else { Store::Unstored };
        (store, tier.is_stored() && ov != Some(false))
    }
    fn lower_col(&mut self, logical: &str, table: &str, col: &ColDef) {
        let proj = OpSpec::new("_project", Key::default(), "python", "fieldgraph.calls:_project");
        let (op, params, constants) = match &col.value {
            Expr::Call { callee, args, .. } => {
                let cname = callee_name(callee).unwrap_or("op");
                let (p, c) = self.bind_params(cname, args, Some(logical));
                (self.make_op(cname, args), p, c)
            }
            other => (
                proj.clone(),
                BTreeMap::from([("value".into(), self.lower_param(other, Some(logical)))]),
                Key::default(),
            ),
        };
        match &col.pat {
            Pattern::Ident(name, _) | Pattern::Typed { name, .. } => {
                let (store, is_tgt) = self.col_store_and_target(logical, name, col.tier);
                let col_name = if col.tier == Tier::Ephemeral {
                    let h = short_hash(&format!("{table}.{name}"));
                    self.st.eph_col.insert((logical.into(), name.clone()), h.clone());
                    h
                } else {
                    name.clone()
                };
                let tgt = is_tgt.then(|| Target::Column { table: table.into(), column: col_name.clone() });
                let n = Name::Column { table: table.into(), column: col_name };
                self.emit(n, Node::Column { op, params, constants, store }, tgt);
            }
            Pattern::Tuple(_, _) => {
                let names = col.pat.bound_names();
                let parent = short_hash(&format!("{table}.({})", names.join(",")));
                let pn = Name::Column { table: table.into(), column: parent.clone() };
                self.emit(pn, Node::Column { op, params, constants, store: Store::Unstored }, None);
                for f in names {
                    let (store, is_tgt) = self.col_store_and_target(logical, f, col.tier);
                    let node = proj_field_node(&proj, &parent, f, store);
                    let tgt = is_tgt.then(|| Target::Column { table: table.into(), column: f.into() });
                    self.emit(Name::Column { table: table.into(), column: f.into() }, node, tgt);
                }
            }
        }
        self.st
            .defined_cols
            .entry(logical.into())
            .or_default()
            .extend(col.pat.bound_names().into_iter().map(str::to_string));
    }

    fn make_op(&self, name: &str, args: &[Arg]) -> OpSpec {
        let s = &self.st;
        build_op_spec(&self.base_dir, self.report, &s.op_decls, &s.tunes, &s.vars.scalars, name, args)
    }
    fn find_over_table(&self, args: &[Arg]) -> Option<String> {
        args.iter().filter(|a| !is_call_opt(a)).find_map(|a| {
            let r = root_ident(&a.value)?;
            (self.report.tables.contains_key(r) || self.report.views.contains(r))
                .then(|| self.resolve_bind(r))
        })
    }
    fn bind_init_params(&mut self, cname: &str, args: &[Arg]) -> (BTreeMap<String, Param>, Key) {
        let sig: Vec<_> =
            self.report.ops.get(cname).map(|o| o.symbol.init_params().to_vec()).unwrap_or_default();
        bind_args_with_sig(&sig, args, |e| self.lower_param(e, None))
    }
    fn bind_params(
        &mut self,
        cname: &str,
        args: &[Arg],
        table: Option<&str>,
    ) -> (BTreeMap<String, Param>, Key) {
        let lookup = self.st.op_decls.get(cname).map_or(cname, |(c, _)| c.as_str()).to_string();
        let sig: Vec<_> =
            self.report.ops.get(&lookup).map(|o| o.symbol.params().to_vec()).unwrap_or_default();
        bind_args_with_sig(&sig, args, |e| self.lower_param(e, table))
    }
    fn lower_inline_call(&mut self, cname: &str, args: &[Arg]) -> Param {
        let (params, constants) = self.bind_params(cname, args, None);
        let op = self.make_op(cname, args);
        let mut h = blake3::Hasher::new();
        h.update(b"inline-val\0");
        h.update(&op.op_key.0);
        h.update(&constants.0);
        for (k, v) in &params {
            h.update(k.as_bytes());
            h.update(b"=");
            h.update(format!("{v:?}").as_bytes());
            h.update(b"\0");
        }
        let val_name = format!("_v_{}", &h.finalize().to_hex()[..16]);
        self.st.out.graph.nodes.entry(Name::Value(val_name.clone())).or_insert(Node::Value {
            op,
            params,
            constants,
        });
        Param::Value { value: val_name, fields: vec![] }
    }
    fn lower_param(&mut self, expr: &Expr, table: Option<&str>) -> Param {
        match expr {
            Expr::Stream { target, .. } => stream_param(target, |n| self.resolve_bind(n)),
            Expr::Field { base, field, .. } => {
                let (Some(root), chain) = field_chain(base, field) else {
                    return const_param(&expr_to_json_with(expr, &self.st.vars.scalars));
                };
                if Some(root) == table
                    || self.report.tables.contains_key(root)
                    || self.report.views.contains(root)
                {
                    let k = (root.to_string(), chain[0].clone());
                    let column = self.st.eph_col.get(&k).cloned().unwrap_or(k.1);
                    Param::Column { column, fields: chain[1..].to_vec() }
                } else {
                    Param::Value { value: self.resolve_bind(root), fields: chain }
                }
            }
            Expr::Ident(n, _) if self.st.const_binds.contains_key(n) => {
                let c = self.st.const_binds[n].clone();
                self.lower_param(&c, table)
            }
            Expr::Ident(n, _) if self.report.tables.contains_key(n) => whole_row_param(
                n,
                self.st.defined_cols.get(n),
                self.report.tables[n].columns.keys().cloned(),
                &self.st.eph_col,
            ),
            Expr::Ident(n, _) => Param::Value { value: self.resolve_bind(n), fields: vec![] },
            Expr::Call { callee, args, .. } if callee_name(callee) == Some("secret") => Param::Secret(
                args.first().and_then(|a| eval_str_with(&a.value, &self.st.vars.scalars)).unwrap_or_default(),
            ),
            Expr::Call { callee, .. } if callee_name(callee) == Some("env") => {
                const_param(&expr_to_json_with(expr, &self.st.vars.scalars))
            }
            Expr::Call { callee, args, .. }
                if callee_name(callee).is_some_and(|c| self.report.ops.contains_key(c)) =>
            {
                let cname = callee_name(callee).unwrap().to_string();
                self.lower_inline_call(&cname, args)
            }
            Expr::List(xs, _) | Expr::Tuple(xs, _) => {
                Param::List(xs.iter().map(|x| self.lower_param(x, table)).collect())
            }
            Expr::Record(xs, _) => {
                Param::Map(xs.iter().map(|(k, v)| (k.clone(), self.lower_param(v, table))).collect())
            }
            _ => const_param(&expr_to_json_with(expr, &self.st.vars.scalars)),
        }
    }

    fn resolve_bind(&self, name: &str) -> String {
        self.st.eph_bind.get(name).cloned().unwrap_or_else(|| name.to_string())
    }
}
