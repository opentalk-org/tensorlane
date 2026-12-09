//! Lowers a checked `.tlane`/`.trun` project into `fg_logic::ir::GraphSpec`.

use crate::ast::{Expr, Item, Pattern, Tier};
use crate::check::CheckReport;
use crate::deploy::{RunCtx, collect_deploy_config, lower_runs_into};
use crate::names::{BindingOrigin, default_namespace, qualify_table, resolve_project};
use crate::plan::*;
use crate::resolve::Resolved;
use crate::tvar::{TvarBindings, eval_str_with};
use fg_logic::ir::{Exec, Name, Node, OpSpec, Param, Target};
use fg_model::ids::{Domain, Key};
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
    compute_structural_edge_hashes(&out.graph, &mut out.edge_hashes);
    out
}

fn compute_structural_edge_hashes(graph: &fg_logic::ir::GraphSpec, out: &mut BTreeMap<String, Key>) {
    let mut memo: BTreeMap<Name, Key> = BTreeMap::new();
    let mut visiting: std::collections::BTreeSet<Name> = std::collections::BTreeSet::new();
    fn hash_param(
        p: &Param,
        owner_table: Option<&str>,
        graph: &fg_logic::ir::GraphSpec,
        memo: &mut BTreeMap<Name, Key>,
        visiting: &mut std::collections::BTreeSet<Name>,
        buf: &mut Vec<u8>,
    ) {
        match p {
            Param::Column { column, fields } => {
                buf.extend(b"col:");
                let up = owner_table
                    .map(|t| Name::Column { table: t.into(), column: column.clone() })
                    .filter(|n| graph.nodes.contains_key(n));
                if let Some(n) = up {
                    buf.extend(hash_node(&n, graph, memo, visiting).0);
                } else {
                    buf.extend(b"root");
                }
                for f in fields {
                    buf.push(b'.');
                    buf.extend(f.as_bytes());
                }
            }
            Param::Value { value, fields } => {
                buf.extend(b"val:");
                let n = Name::Value(value.clone());
                if graph.nodes.contains_key(&n) {
                    buf.extend(hash_node(&n, graph, memo, visiting).0);
                } else {
                    buf.extend(b"root");
                }
                for f in fields {
                    buf.push(b'.');
                    buf.extend(f.as_bytes());
                }
            }
            Param::List(ps) => {
                buf.extend(b"list[");
                for x in ps {
                    hash_param(x, owner_table, graph, memo, visiting, buf);
                    buf.push(b',');
                }
                buf.push(b']');
            }
            Param::Map(ps) => {
                buf.extend(b"map{");
                for (k, x) in ps {
                    buf.extend(k.as_bytes());
                    buf.push(b':');
                    hash_param(x, owner_table, graph, memo, visiting, buf);
                    buf.push(b',');
                }
                buf.push(b'}');
            }
            Param::Constant { hash, .. } => {
                buf.extend(b"const:");
                buf.extend(hash.0);
            }
            Param::Stream { table, column, fields } => {
                buf.extend(b"stream:");
                let up = column
                    .as_ref()
                    .map(|c| Name::Column { table: table.clone(), column: c.clone() })
                    .filter(|n| graph.nodes.contains_key(n))
                    .or_else(|| {
                        [Name::Rows(table.clone()), Name::View(table.clone())]
                            .into_iter()
                            .find(|n| graph.nodes.contains_key(n))
                    });
                if let Some(n) = up {
                    buf.extend(hash_node(&n, graph, memo, visiting).0);
                } else {
                    buf.extend(b"root");
                }
                for f in fields {
                    buf.push(b'.');
                    buf.extend(f.as_bytes());
                }
            }
            Param::Result { table, fields } => {
                buf.extend(b"res:");
                let up = [Name::Rows(table.clone()), Name::View(table.clone()), Name::Value(table.clone())]
                    .into_iter()
                    .find(|n| graph.nodes.contains_key(n));
                if let Some(n) = up {
                    buf.extend(hash_node(&n, graph, memo, visiting).0);
                } else {
                    buf.extend(b"root");
                }
                for f in fields {
                    buf.push(b'.');
                    buf.extend(f.as_bytes());
                }
            }
            Param::Secret(s) => {
                buf.extend(b"secret:");
                buf.extend(s.as_bytes());
            }
        }
    }
    fn hash_node(
        name: &Name,
        graph: &fg_logic::ir::GraphSpec,
        memo: &mut BTreeMap<Name, Key>,
        visiting: &mut std::collections::BTreeSet<Name>,
    ) -> Key {
        if let Some(&k) = memo.get(name) {
            return k;
        }
        if !visiting.insert(name.clone()) {
            return Key::derive(Domain::Edge, &[b"cycle"]);
        }
        let owner = match name {
            Name::Column { table, .. } | Name::Writer { table, .. } => Some(table.as_str()),
            Name::Rows(t) | Name::View(t) => Some(t.as_str()),
            _ => None,
        };
        let mut buf = Vec::new();
        match graph.nodes.get(name) {
            Some(
                Node::Column { op, params, constants, .. }
                | Node::Rows { op, params, constants, .. }
                | Node::Value { op, params, constants }
                | Node::Actor { op, params, constants },
            ) => {
                buf.extend(op.op_key.0);
                buf.extend(constants.0);
                for (k, p) in params {
                    buf.extend(k.as_bytes());
                    buf.push(b'=');
                    hash_param(p, owner, graph, memo, visiting, &mut buf);
                    buf.push(b';');
                }
            }
            Some(Node::View { sql, params }) => {
                buf.extend(b"view:");
                buf.extend(sql.as_bytes());
                buf.extend(params.as_bytes());
            }
            _ => buf.extend(b"other"),
        }
        visiting.remove(name);
        let key = Key::derive(Domain::Edge, &[&buf]);
        memo.insert(name.clone(), key);
        key
    }
    for (name, node) in &graph.nodes {
        let (Node::Column { .. } | Node::Rows { .. } | Node::Value { .. }) = node else { continue };
        let node_name = match name {
            Name::Column { table, column } => format!("{table}.{column}"),
            Name::Rows(t) | Name::Value(t) => t.clone(),
            _ => continue,
        };
        out.insert(node_name, hash_node(name, graph, &mut memo, &mut visiting));
    }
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
}
