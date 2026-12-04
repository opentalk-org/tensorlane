//! Lowers a checked `.lane` project into `fg_logic::ir::GraphSpec`.

use crate::ast::{Arg, ColDef, Expr, Item, Pattern, SqlPart, TableBlock, Tier};
use crate::check::CheckReport;
use crate::plan::*;
use crate::resolve::Resolved;
use fg_logic::ir::{Exec, GraphSpec, Name, Node, OpSpec, Param, Store, Target};
use fg_model::ids::{Domain, Key};
use fg_model::rpc::{RunOptions, TableOptions, WorkerDef};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub use crate::plan::{PlanEntry, PlanReport, PlanStatus, plan_diff};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableInit {
    pub name: String,
    pub fields: Vec<(String, String)>,
    pub literal_rows: Vec<serde_json::Value>,
    pub options: TableOptions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub targets: BTreeSet<Target>,
    pub options: RunOptions,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Lowered {
    pub project: Option<String>,
    pub default_store: Option<String>,
    pub graph: GraphSpec,
    pub workers: Vec<WorkerDef>,
    pub tables: Vec<TableInit>,
    pub runs: BTreeMap<String, RunSpec>,
    pub tags: Vec<String>,
}

#[derive(Default)]
struct State {
    tunes: HashMap<String, Exec>,
    storage: HashMap<String, TableOptions>,
    eph_bind: HashMap<String, String>,
    eph_col: HashMap<(String, String), String>,
    writers_by_src: HashMap<String, Vec<String>>,
    multi_tables: BTreeSet<String>,
    group: Option<String>,
    out: Lowered,
}

/// Lower a resolved and statically checked `.lane` project into `fg_logic::ir::GraphSpec`.
pub fn lower(resolved: &Resolved, report: &CheckReport) -> Lowered {
    let mut ctx = Lowerer { report, st: State::default() };
    ctx.collect_config(&resolved.items);
    ctx.lower_items(&resolved.items);
    ctx.lower_runs(&resolved.items);
    ctx.st.out
}

struct Lowerer<'a> {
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
            let actual =
                if *tier == Tier::Ephemeral && !matches!(value, Expr::Loop { .. } | Expr::Actor { .. }) {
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
                    let node = Node::View { sql: self.render_sql(parts), params: sql_params_json(params) };
                    let tgt = stored.then(|| Target::Table(actual.clone()));
                    self.emit(Name::View(actual), node, tgt);
                }
                Expr::Actor { callee, args, .. } => {
                    let op = self.make_op(callee_name(callee).unwrap_or(&actual));
                    let (params, constants) = self.bind_params(args, None);
                    self.emit(Name::Actor(actual), Node::Actor { op, params, constants }, None);
                }
                Expr::Loop { body, .. } => {
                    let prev = self.st.group.replace(logical);
                    self.lower_items(body);
                    self.st.group = prev;
                }
                Expr::Call { callee, args, .. } => {
                    let cname = callee_name(callee).unwrap_or(&actual);
                    if matches!(cname, "secret" | "param" | "env" | "remote") {
                        continue;
                    }
                    let op = self.make_op(cname);
                    let (params, constants) = self.bind_params(args, None);
                    if self.report.splits.contains(&logical) {
                        let by = find_stream_by(args);
                        let node =
                            Node::Rows { op, params, constants, over: None, id_field: "id".into(), by };
                        self.emit(Name::Rows(actual), node, None);
                    } else {
                        let tgt = stored.then(|| Target::Value(actual.clone()));
                        self.emit(Name::Value(actual), Node::Value { op, params, constants }, tgt);
                    }
                }
                Expr::Field { base, field, .. } if field == "return" => {
                    if let Expr::Ident(src, _) = base.as_ref() {
                        let pr = Param::Result { table: self.resolve_bind(src), fields: vec![] };
                        let op = OpSpec::new("_result", Key::default(), "builtin", "result");
                        let params = BTreeMap::from([("in".into(), pr)]);
                        let tgt = stored.then(|| Target::Value(actual.clone()));
                        self.emit(
                            Name::Value(actual),
                            Node::Value { op, params, constants: Key::default() },
                            tgt,
                        );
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
                        let node =
                            Node::View { sql: self.render_sql(parts), params: sql_params_json(params) };
                        self.emit(Name::View(table.into()), node, None);
                    }
                    Expr::Call { callee, args, .. } => {
                        let (cname, over) = (callee_name(callee).unwrap_or("op"), find_over_table(args));
                        let (params, constants) = self.bind_params(args, over.as_deref());
                        let id_field =
                            src.key.as_ref().map_or_else(|| "id".into(), |k| eval_str(k).unwrap_or_default());
                        let rname =
                            if multi { short_hash(&format!("{table}:w{idx}:{cname}")) } else { table.into() };
                        let (op, by) = (self.make_op(cname), find_stream_by(args));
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
        tb.columns.iter().for_each(|col| self.lower_col(table, col));
    }

    fn emit_writer(&mut self, table: &str, s: &str) {
        self.st.writers_by_src.entry(s.into()).or_default().push(table.into());
        let wn = Name::Writer { table: table.into(), source: self.resolve_bind(s) };
        self.emit(wn, Node::Writer { column: None, rank: None }, None);
    }

    fn lower_col(&mut self, table: &str, col: &ColDef) {
        let proj = OpSpec::new("_project", Key::default(), "builtin", "project");
        let (op, params, constants) = match &col.value {
            Expr::Call { callee, args, .. } => {
                let (p, c) = self.bind_params(args, Some(table));
                (self.make_op(callee_name(callee).unwrap_or("op")), p, c)
            }
            other => (
                proj.clone(),
                BTreeMap::from([("in".into(), self.lower_param(other, Some(table)))]),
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
                    let pc = Param::Column { column: parent.clone(), fields: vec![f.into()] };
                    let node = Node::Column {
                        op: proj.clone(),
                        params: BTreeMap::from([("in".into(), pc)]),
                        constants: Key::default(),
                        store,
                    };
                    self.emit(Name::Column { table: table.into(), column: f.into() }, node, col_tgt(f));
                }
            }
        }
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

    fn make_op(&self, name: &str) -> OpSpec {
        let (k, entry) = self.report.ops.get(name).map_or_else(
            || (Key::derive(Domain::Op, &[name.as_bytes()]), name.into()),
            |i| (i.op_key, format!("{}:{}", i.source, i.py_name)),
        );
        let mut op = OpSpec::new(name, k, "python", &entry);
        op.exec = self.st.tunes.get(name).cloned().unwrap_or_default();
        op
    }

    fn bind_params(&self, args: &[Arg], table: Option<&str>) -> (BTreeMap<String, Param>, Key) {
        let (mut params, mut h) = (BTreeMap::new(), blake3::Hasher::new());
        for (i, a) in args.iter().enumerate() {
            let k = a.name.clone().unwrap_or_else(|| format!("arg{i}"));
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
            Expr::Stream { target, .. } => {
                let (t, col) = match target.as_ref() {
                    Expr::Field { base, field, .. } => {
                        (self.resolve_bind(&expr_path(base).unwrap_or_default()), Some(field.clone()))
                    }
                    Expr::VersionAt { base, tag, .. } => {
                        (format!("{}@{tag}", expr_path(base).unwrap_or_default()), None)
                    }
                    other => (self.resolve_bind(&expr_path(other).unwrap_or_default()), None),
                };
                Param::Stream { table: t, column: col, fields: vec![] }
            }
            Expr::Field { base, field, .. } => {
                let (mut chain, mut cur) = (vec![field.clone()], base.as_ref());
                while let Expr::Field { base: b, field: f, .. } = cur {
                    chain.push(f.clone());
                    cur = b.as_ref();
                }
                chain.reverse();
                let Expr::Ident(root, _) = cur else { return const_param(&expr_to_json(expr)) };
                if Some(root.as_str()) == table || self.report.tables.contains_key(root) {
                    let k = (root.clone(), chain[0].clone());
                    let column = self.st.eph_col.get(&k).cloned().unwrap_or(k.1);
                    Param::Column { column, fields: chain[1..].to_vec() }
                } else {
                    Param::Value { value: self.resolve_bind(root), fields: chain }
                }
            }
            Expr::Ident(n, _) if self.report.tables.contains_key(n) => {
                Param::Column { column: "*".into(), fields: vec![] }
            }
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

    fn render_sql(&self, parts: &[SqlPart]) -> String {
        let one = |p: &SqlPart| match p {
            SqlPart::Text(t) => t.clone(),
            SqlPart::Interp(Expr::VersionAt { base, tag, .. }) => {
                format!("\"{}@{tag}\"", expr_path(base).unwrap_or_default())
            }
            SqlPart::Interp(Expr::Ident(n, _)) => self.resolve_bind(n),
            SqlPart::Interp(other) => expr_path(other).unwrap_or_default(),
        };
        parts.iter().map(one).collect()
    }

    fn resolve_bind(&self, name: &str) -> String {
        self.st.eph_bind.get(name).cloned().unwrap_or_else(|| name.to_string())
    }
}
