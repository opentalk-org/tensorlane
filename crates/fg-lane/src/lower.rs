//! Lowers a checked `.tlane`/`.trun` project into `fg_logic::ir::GraphSpec`.

use crate::ast::{Expr, Item, Pattern, Tier};
use crate::check::CheckReport;
use crate::deploy::{RunCtx, collect_deploy_config, lower_runs_into};
use crate::names::{BindingOrigin, default_namespace, qualify_table, resolve_project};
use crate::plan::*;
use crate::resolve::Resolved;
use crate::tvar::{TvarBindings, eval_str_with};
use fg_logic::ir::{Exec, Name, Node, OpSpec, Param, Target};
use fg_model::ids::Key;
use fg_model::rpc::TableOptions;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

pub use crate::plan::{Lowered, PlanEntry, PlanReport, PlanStatus, RunSpec, TableInit, plan_diff};

#[derive(Default)]
pub(crate) struct State {
    pub(crate) vars: TvarBindings,
    pub(crate) tunes: HashMap<String, Exec>,
    pub(crate) storage: HashMap<String, TableOptions>,
    pub(crate) cache_overrides: HashMap<String, bool>,
    pub(crate) eph_bind: HashMap<String, String>,
    pub(crate) eph_col: HashMap<(String, String), String>,
    pub(crate) const_binds: HashMap<String, Expr>,
    pub(crate) op_decls: HashMap<String, (String, BTreeMap<String, Param>)>,
    pub(crate) defined_cols: HashMap<String, BTreeSet<String>>,
    pub(crate) writers_by_src: HashMap<String, Vec<String>>,
    pub(crate) multi_tables: BTreeSet<String>,
    pub(crate) group: Option<String>,
    pub(crate) cur_item: Option<usize>,
    pub(crate) cur_col: Option<usize>,
    pub(crate) roots: BTreeMap<(String, String), usize>,
    pub(crate) out: Lowered,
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
    lower_with_keep(resolved, report, extra_vars, project_override, &fg_logic::value_edge::KeepMap::default())
}
pub fn lower_with_keep(
    resolved: &Resolved,
    report: &CheckReport,
    extra_vars: &TvarBindings,
    project_override: Option<&str>,
    keep: &fg_logic::value_edge::KeepMap,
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
    for (local, seed) in &ctx.st.vars.tables {
        if let crate::tvar::TableSeed::Store(ptr) = seed
            && !ptr.trim().is_empty()
        {
            let p = ptr.trim().to_owned();
            ctx.st.eph_bind.insert(local.clone(), p.clone());
            ctx.st.out.table_names.insert(local.clone(), p);
        }
    }
    ctx.lower_items(&resolved.items);
    let State { eph_bind, eph_col, writers_by_src, multi_tables, vars, mut roots, mut out, .. } = ctx.st;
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
    crate::lower_hash::compute_structural_edge_hashes(&out.graph, keep, &mut roots, &mut out.edge_hashes);
    crate::lower_hash::populate_ve_tables(
        &out.graph,
        &out.tables,
        &out.seeds,
        &roots,
        &out.edge_hashes,
        &mut out.ve_tables,
    );
    out.graph.edge_hashes = out.edge_hashes.clone();
    out.graph.ve_tables = out.ve_tables.clone();
    out.resolved = Some(std::sync::Arc::new(resolved.clone()));
    out
}
pub(crate) struct Lowerer<'a> {
    pub(crate) base_dir: PathBuf,
    pub(crate) report: &'a CheckReport,
    project: String,
    origins: HashMap<String, BindingOrigin>,
    default_ns: String,
    pub(crate) st: State,
}

impl Lowerer<'_> {
    pub(crate) fn emit(&mut self, n: Name, node: Node, tgt: Option<Target>) {
        self.st.out.graph.nodes.insert(n.clone(), node);
        if let Some(i) = self.st.cur_item {
            self.st.out.node_origin.entry(n.clone()).or_insert((i, self.st.cur_col));
        }
        if let Some(t) = tgt {
            self.st.out.graph.targets.insert(t);
        }
        if let Some(g) = &self.st.group {
            self.st.out.graph.groups.entry(g.clone()).or_default().insert(n);
        }
    }
    fn lower_items(&mut self, items: &[Item]) {
        let track_top = self.st.cur_item.is_none();
        for (idx, item) in items.iter().enumerate() {
            if track_top {
                self.st.cur_item = Some(idx);
                self.st.cur_col = None;
            }
            match item {
                Item::OpDecl { name, value, .. } => self.lower_op_decl(name, value, false),
                Item::ActorDecl { name, value, .. } => self.lower_op_decl(name, value, true),
                Item::Let { pat, tier, value, .. } => self.lower_let(pat, *tier, value),
                _ => {}
            }
        }
        if track_top {
            self.st.cur_item = None;
            self.st.cur_col = None;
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
        let actual = if tier == Tier::Ephemeral && !matches!(value, Expr::Loop { .. } | Expr::Actor { .. }) {
            let h = match value {
                Expr::Call { callee, args, .. } => {
                    let cname = callee_name(callee).unwrap_or("op");
                    let over = self.find_over_table(args);
                    let (params, constants) = self.bind_params(cname, args, over.as_deref());
                    let op = self.make_op(cname, args);
                    crate::lower_hash::structural_call_id(
                        &op,
                        &constants,
                        &params,
                        "let",
                        &self.st.out.graph,
                        over.as_deref(),
                        &mut self.st.roots,
                    )
                }
                Expr::Sql { params, parts, .. } => {
                    let sql = render_sql(parts, |n| self.resolve_bind(n));
                    let pjson = sql_params_json(params, &self.st.vars.scalars);
                    crate::lower_hash::structural_sql_id(&sql, &pjson, &self.st.out.graph, &mut self.st.roots)
                }
                _ => short_hash(&format!("let:expr:{:?}", self.st.out.graph.nodes.len())),
            };
            self.st.eph_bind.insert(logical.clone(), h.clone());
            h
        } else if is_table_like {
            let g = match self.st.vars.tables.get(&logical) {
                Some(crate::tvar::TableSeed::Store(ptr)) if !ptr.trim().is_empty() => ptr.trim().to_owned(),
                _ => {
                    let (ns, raw) = self
                        .origins
                        .get(&logical)
                        .map_or((self.default_ns.as_str(), logical.as_str()), |o| {
                            (o.namespace.as_str(), o.raw_name.as_str())
                        });
                    qualify_table(&self.project, ns, raw)
                }
            };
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
}
