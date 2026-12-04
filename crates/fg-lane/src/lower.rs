//! Lowers a checked `.lane` project into `fg_logic::ir::GraphSpec`.

use crate::ast::{Arg, ColDef, Expr, Item, Pattern, TableBlock, Tier};
use crate::check::CheckReport;
use crate::dag::{const_param, field_chain, resolve_entry_source, root_ident, stream_param, whole_row_param};
use crate::plan::*;
use crate::resolve::Resolved;
use fg_logic::ir::{Exec, Name, Node, OpSpec, Param, Store, Target};
use fg_model::ids::{Domain, Key};
use fg_model::rpc::TableOptions;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

pub use crate::plan::{Lowered, PlanEntry, PlanReport, PlanStatus, RunSpec, TableInit, plan_diff};

#[derive(Default)]
struct State {
    tunes: HashMap<String, Exec>,
    storage: HashMap<String, TableOptions>,
    eph_bind: HashMap<String, String>,
    eph_col: HashMap<(String, String), String>,
    const_binds: HashMap<String, Expr>,
    actors: HashMap<String, (String, BTreeMap<String, Param>)>,
    defined_cols: HashMap<String, BTreeSet<String>>,
    writers_by_src: HashMap<String, Vec<String>>,
    multi_tables: BTreeSet<String>,
    group: Option<String>,
    out: Lowered,
}

/// Lower a resolved and statically checked `.lane` project into `fg_logic::ir::GraphSpec`.
pub fn lower(resolved: &Resolved, report: &CheckReport) -> Lowered {
    let base_dir =
        resolved.entry.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")).to_path_buf();
    let mut ctx = Lowerer { base_dir, report, st: State::default() };
    ctx.collect_config(&resolved.items);
    ctx.lower_items(&resolved.items);
    ctx.lower_runs(&resolved.items);
    ctx.st.out
}

struct Lowerer<'a> {
    base_dir: PathBuf,
    report: &'a CheckReport,
    st: State,
}

impl Lowerer<'_> {
    fn collect_config(&mut self, items: &[Item]) {
        for item in items {
            match item {
                Item::Project { name, args, .. } => {
                    self.st.out.project = Some(name.clone());
                    self.st.out.default_store = find_arg(args, "store").and_then(|a| eval_str(&a.value));
                }
                Item::Tune { targets, args, .. } => {
                    let e = parse_exec(args);
                    targets.iter().filter_map(expr_path).for_each(|n| _ = self.st.tunes.insert(n, e.clone()));
                }
                Item::Storage { target, args, .. } => {
                    expr_path(target).map(|n| self.st.storage.insert(n, parse_storage_opts(args)));
                }
                Item::Worker { name, args, .. } => self.st.out.workers.push(lower_worker(name, args)),
                _ => {}
            }
        }
    }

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
            let Item::Let { pat, tier, value, .. } = item else { continue };
            let logical = pat.bound_names()[0].to_string();
            if is_const_binding(value) {
                self.st.const_binds.insert(logical, value.clone());
                continue;
            }
            let actual = if *tier == Tier::Ephemeral
                && !matches!(value, Expr::Loop { .. } | Expr::Actor { .. } | Expr::Sql { .. })
            {
                let h = short_hash(&format!("let:{logical}"));
                self.st.eph_bind.insert(logical.clone(), h.clone());
                h
            } else {
                logical.clone()
            };
            let stored = tier.is_stored();
            match value {
                Expr::TableBlock(tb, _) => self.lower_table(&actual, *tier, tb),
                Expr::Sql { params, parts, .. } => {
                    let node = Node::View {
                        sql: render_sql(parts, |n| self.resolve_bind(n)),
                        params: sql_params_json(params),
                    };
                    self.emit(Name::View(actual.clone()), node, stored.then_some(Target::Table(actual)));
                }
                Expr::Actor { callee, args, .. } => {
                    let cname = callee_name(callee).unwrap_or(&actual);
                    let (op, (params, constants)) =
                        (self.make_op(cname, args), self.bind_params(cname, args, None));
                    self.st.actors.insert(actual.clone(), (cname.into(), params.clone()));
                    self.emit(Name::Actor(actual), Node::Actor { op, params, constants }, None);
                }
                Expr::Loop { body, .. } => {
                    let prev = self.st.group.replace(logical);
                    self.lower_items(body);
                    self.st.group = prev;
                }
                Expr::Call { callee, args, .. } => {
                    let cname = callee_name(callee).unwrap_or(&actual);
                    let (op, over) = (self.make_op(cname, args), self.find_over_table(args));
                    let (params, constants) = self.bind_params(cname, args, over.as_deref());
                    if self.report.splits.contains(&logical) {
                        let by = find_stream_by(args);
                        let id_field = find_arg(args, "key")
                            .and_then(|a| eval_str(&a.value))
                            .unwrap_or_else(|| "id".into());
                        self.emit(
                            Name::Rows(actual),
                            Node::Rows { op, params, constants, over, id_field, by },
                            None,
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

    fn lower_table(&mut self, table: &str, tier: Tier, tb: &TableBlock) {
        let mut opts = self.st.storage.get(table).cloned().unwrap_or_default();
        if tier == Tier::DiskCached {
            opts.disk_cache = Some(true);
        }
        if tb.sources.is_empty() {
            opts.create_only = true;
            let fields = tb.fields.iter().map(|f| (f.name.clone(), fmt_type(&f.ty))).collect();
            let init = TableInit { name: table.into(), fields, literal_rows: vec![], options: opts };
            self.st.out.tables.push(init);
        } else {
            let multi = tb.sources.len() > 1;
            if multi {
                self.st.multi_tables.insert(table.into());
            }
            for (idx, src) in tb.sources.iter().enumerate() {
                match &src.expr {
                    Expr::Ident(s, _) => self.emit_writer(table, s),
                    Expr::Index { base, .. } => {
                        if let Expr::Ident(s, _) = base.as_ref() {
                            self.emit_writer(table, s);
                        }
                    }
                    Expr::List(xs, _) => {
                        let literal_rows = xs.iter().map(expr_to_json).collect();
                        let t = TableInit {
                            name: table.into(),
                            fields: vec![],
                            literal_rows,
                            options: opts.clone(),
                        };
                        self.st.out.tables.push(t);
                    }
                    Expr::Sql { params, parts, .. } => {
                        let node = Node::View {
                            sql: render_sql(parts, |n| self.resolve_bind(n)),
                            params: sql_params_json(params),
                        };
                        self.emit(Name::View(table.into()), node, None);
                    }
                    Expr::Call { callee, args, .. } => {
                        let (cname, over) = (callee_name(callee).unwrap_or("op"), self.find_over_table(args));
                        let (params, constants) = self.bind_params(cname, args, over.as_deref());
                        let key_expr = src.key.as_ref().or_else(|| find_arg(args, "key").map(|a| &a.value));
                        let id_field =
                            key_expr.map_or_else(|| "id".into(), |k| eval_str(k).unwrap_or_default());
                        let rname =
                            if multi { short_hash(&format!("{table}:w{idx}:{cname}")) } else { table.into() };
                        let (op, by) = (self.make_op(cname, args), find_stream_by(args));
                        self.emit(
                            Name::Rows(rname.clone()),
                            Node::Rows { op, params, constants, over, id_field, by },
                            None,
                        );
                        if multi {
                            let wn = Name::Writer { table: table.into(), source: rname };
                            self.emit(wn, Node::Writer { column: None, rank: None }, None);
                        }
                    }
                    _ => {}
                }
            }
            if tier.is_stored() {
                self.st.out.graph.targets.insert(Target::Table(table.into()));
            }
        }
        let col_defs: BTreeSet<&str> = tb.columns.iter().flat_map(|c| c.pat.bound_names()).collect();
        let base = self.report.tables.get(table).map_or_default(|t| {
            t.columns
                .keys()
                .filter(|c| !c.starts_with('_') && !col_defs.contains(c.as_str()))
                .cloned()
                .collect()
        });
        self.st.defined_cols.insert(table.into(), base);
        tb.columns.iter().for_each(|col| self.lower_col(table, col));
    }

    fn emit_writer(&mut self, table: &str, s: &str) {
        self.st.writers_by_src.entry(s.into()).or_default().push(table.into());
        let wn = Name::Writer { table: table.into(), source: self.resolve_bind(s) };
        self.emit(wn, Node::Writer { column: None, rank: None }, None);
    }

    fn lower_col(&mut self, table: &str, col: &ColDef) {
        let proj = OpSpec::new("_project", Key::default(), "python", "fieldgraph.calls:_project");
        let (op, params, constants) = match &col.value {
            Expr::Call { callee, args, .. } => {
                let cname = callee_name(callee).unwrap_or("op");
                let (p, c) = self.bind_params(cname, args, Some(table));
                (self.make_op(cname, args), p, c)
            }
            other => (
                proj.clone(),
                BTreeMap::from([("value".into(), self.lower_param(other, Some(table)))]),
                Key::default(),
            ),
        };
        let store = if col.tier.is_stored() { Store::Stored } else { Store::Unstored };
        let col_tgt = |c: &str| {
            (store == Store::Stored).then(|| Target::Column { table: table.into(), column: c.into() })
        };
        match &col.pat {
            Pattern::Ident(name, _) | Pattern::Typed { name, .. } => {
                let col_name = if col.tier == Tier::Ephemeral {
                    let h = short_hash(&format!("{table}.{name}"));
                    self.st.eph_col.insert((table.into(), name.clone()), h.clone());
                    h
                } else {
                    name.clone()
                };
                let (n, tgt) =
                    (Name::Column { table: table.into(), column: col_name.clone() }, col_tgt(&col_name));
                self.emit(n, Node::Column { op, params, constants, store }, tgt);
            }
            Pattern::Tuple(_, _) => {
                let names = col.pat.bound_names();
                let parent = short_hash(&format!("{table}.({})", names.join(",")));
                let pn = Name::Column { table: table.into(), column: parent.clone() };
                self.emit(pn, Node::Column { op, params, constants, store: Store::Unstored }, None);
                for f in names {
                    let pc = Param::Column { column: parent.clone(), fields: Vec::new() };
                    let fc = const_param(&serde_json::Value::String(f.into()));
                    let fk = if let Param::Constant { hash, .. } = &fc { *hash } else { Key::default() };
                    let node = Node::Column {
                        op: proj.clone(),
                        params: BTreeMap::from([("value".into(), pc), ("field".into(), fc)]),
                        constants: fk,
                        store,
                    };
                    self.emit(Name::Column { table: table.into(), column: f.into() }, node, col_tgt(f));
                }
            }
        }
        let defs = self.st.defined_cols.entry(table.into()).or_default();
        defs.extend(col.pat.bound_names().into_iter().map(str::to_string));
    }

    fn lower_runs(&mut self, items: &[Item]) {
        for item in items {
            let Item::Run { name, args, .. } = item else { continue };
            let mut targets = BTreeSet::new();
            for a in args.iter().filter(|a| a.name.is_none()) {
                match &a.value {
                    Expr::Field { base, field, .. } => {
                        if let Expr::Ident(tbl, _) = base.as_ref() {
                            let col = self.st.eph_col.get(&(tbl.clone(), field.clone())).unwrap_or(field);
                            targets.insert(Target::Column { table: tbl.clone(), column: col.clone() });
                        }
                    }
                    Expr::Ident(n, _) => {
                        let r = self.resolve_bind(n);
                        match self.st.writers_by_src.get(n) {
                            Some(ds) if ds.iter().any(|t| self.st.multi_tables.contains(t)) => {
                                targets.extend(
                                    ds.iter().map(|t| Target::Writer { table: t.clone(), source: r.clone() }),
                                );
                            }
                            _ if self.report.values.contains(n) => _ = targets.insert(Target::Value(r)),
                            _ => _ = targets.insert(Target::Table(r)),
                        }
                    }
                    _ => {}
                }
            }
            let options = parse_run_options(name, args, &mut self.st.out.tags);
            self.st.out.runs.insert(name.clone(), RunSpec { targets, options });
        }
    }

    fn make_op(&self, name: &str, args: &[Arg]) -> OpSpec {
        let lookup = self.st.actors.get(name).map_or(name, |(c, _)| c.as_str());
        let (k, mut entry) = self.report.ops.get(lookup).map_or_else(
            || (Key::derive(Domain::Op, &[name.as_bytes()]), name.into()),
            |i| (i.op_key, format!("{}:{}", resolve_entry_source(&self.base_dir, &i.source), i.py_name)),
        );
        if let Some(r) = find_arg(args, "resume").and_then(|a| eval_str(&a.value)) {
            entry.push_str(&format!("?resume={r}"));
        }
        let mut op = OpSpec::new(name, k, "python", &entry);
        if let Some((_, init)) = self.st.actors.get(name) {
            op.init = init.clone();
        }
        op.exec = self.st.tunes.get(name).cloned().unwrap_or_default();
        op
    }

    fn find_over_table(&self, args: &[Arg]) -> Option<String> {
        args.iter().filter(|a| !is_call_opt(a)).find_map(|a| {
            let root = root_ident(&a.value)?;
            (self.report.tables.contains_key(root) || self.report.views.contains(root))
                .then(|| self.resolve_bind(root))
        })
    }

    fn bind_params(&self, cname: &str, args: &[Arg], table: Option<&str>) -> (BTreeMap<String, Param>, Key) {
        let lookup = self.st.actors.get(cname).map_or(cname, |(c, _)| c.as_str());
        let sig = self.report.ops.get(lookup).map(|o| o.symbol.params()).unwrap_or_default();
        let (mut params, mut h, mut pos) = (BTreeMap::new(), blake3::Hasher::new(), 0usize);
        for a in args.iter().filter(|a| !is_call_opt(a)) {
            let k = a.name.clone().unwrap_or_else(|| {
                let n = sig.get(pos).map(|p| p.name.clone()).unwrap_or_else(|| format!("arg{pos}"));
                pos += 1;
                n
            });
            let p = self.lower_param(&a.value, table);
            if let Param::Constant { hash, .. } = &p {
                h.update(k.as_bytes()).update(&hash.0);
            }
            params.insert(k, p);
        }
        (params, Key(h.finalize().as_bytes()[..16].try_into().unwrap()))
    }

    fn lower_param(&self, expr: &Expr, table: Option<&str>) -> Param {
        match expr {
            Expr::Stream { target, .. } => stream_param(target, |n| self.resolve_bind(n)),
            Expr::Field { base, field, .. } => {
                let (Some(root), chain) = field_chain(base, field) else {
                    return const_param(&expr_to_json(expr));
                };
                if Some(root) == table || self.report.tables.contains_key(root) {
                    let k = (root.to_string(), chain[0].clone());
                    let column = self.st.eph_col.get(&k).cloned().unwrap_or(k.1);
                    Param::Column { column, fields: chain[1..].to_vec() }
                } else {
                    Param::Value { value: self.resolve_bind(root), fields: chain }
                }
            }
            Expr::Ident(n, _) if self.st.const_binds.contains_key(n) => {
                self.lower_param(&self.st.const_binds[n], table)
            }
            Expr::Ident(n, _) if self.report.tables.contains_key(n) => whole_row_param(
                n,
                self.st.defined_cols.get(n),
                self.report.tables[n].columns.keys().cloned(),
                &self.st.eph_col,
            ),
            Expr::Ident(n, _) => Param::Value { value: self.resolve_bind(n), fields: vec![] },
            Expr::Call { callee, args, .. } if callee_name(callee) == Some("secret") => {
                Param::Secret(args.first().and_then(|a| eval_str(&a.value)).unwrap_or_default())
            }
            Expr::List(xs, _) | Expr::Tuple(xs, _) => {
                Param::List(xs.iter().map(|x| self.lower_param(x, table)).collect())
            }
            Expr::Record(xs, _) => {
                Param::Map(xs.iter().map(|(k, v)| (k.clone(), self.lower_param(v, table))).collect())
            }
            _ => const_param(&expr_to_json(expr)),
        }
    }

    fn resolve_bind(&self, name: &str) -> String {
        self.st.eph_bind.get(name).cloned().unwrap_or_else(|| name.to_string())
    }
}
