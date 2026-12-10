//! Table, column, and parameter lowering for `Lowerer`.

use crate::ast::{Arg, ColDef, Expr, Pattern, TableBlock, Tier};
use crate::dag::{const_param, field_chain, root_ident, stream_param, whole_row_param};
use crate::deploy::{bind_args_with_sig, build_op_spec, proj_field_node};
use crate::lower::Lowerer;
use crate::plan::{
    TableInit, callee_name, expr_path, find_arg, find_stream_by, fmt_type, is_call_opt, render_sql,
    sql_params_json, typed_split_view,
};
use crate::tvar::{TableSeed, eval_str_with, expr_to_json_with};
use fg_logic::ir::{Name, Node, OpSpec, Param, Store, Target};
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet};

impl Lowerer<'_> {
    pub(crate) fn lower_table(&mut self, logical: &str, table: &str, tier: Tier, tb: &TableBlock) {
        let mut opts = self.st.storage.get(logical).cloned().unwrap_or_default();
        if tier == Tier::DiskCached && opts.disk_cache.is_none() {
            opts.disk_cache = Some(true);
        }
        if tb.sources.is_empty() {
            opts.create_only = true;
            crate::lower_hash::root_ord(&mut self.st.roots, "__root_tbl__", table);
            self.st.out.table_options.insert(table.into(), opts.clone());
            let fields: Vec<(String, String)> =
                tb.fields.iter().map(|f| (f.name.clone(), fmt_type(&f.ty))).collect();
            for (name, _) in &fields {
                if !name.starts_with('_') {
                    crate::lower_hash::root_ord(&mut self.st.roots, table, name);
                }
            }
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
                                Some((_, sql)) => {
                                    let v = crate::lower_hash::structural_sql_id(
                                        &sql,
                                        "{}",
                                        &self.st.out.graph,
                                        &mut self.st.roots,
                                    );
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
                        let (op, by) =
                            (self.make_op(cname, args), find_stream_by(args, &self.st.vars.scalars));
                        let rname = if multi {
                            crate::lower_hash::structural_call_id(
                                &op,
                                &constants,
                                &params,
                                &format!("w{idx}"),
                                &self.st.out.graph,
                                over.as_deref(),
                                &mut self.st.roots,
                            )
                        } else {
                            table.into()
                        };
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
        for (ci, col) in tb.columns.iter().enumerate() {
            let prev = self.st.cur_col.replace(ci);
            self.lower_col(logical, table, col);
            self.st.cur_col = prev;
        }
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
                    let base = crate::lower_hash::structural_call_id(
                        &op,
                        &constants,
                        &params,
                        "col",
                        &self.st.out.graph,
                        Some(table),
                        &mut self.st.roots,
                    );
                    let mut h = base.clone();
                    let mut n_try = 1usize;
                    while let Some(Node::Column { params: prev, .. }) =
                        self.st.out.graph.nodes.get(&Name::Column { table: table.into(), column: h.clone() })
                        && prev != &params
                    {
                        h = format!("{base}_{n_try}");
                        n_try += 1;
                    }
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
                let base = crate::lower_hash::structural_call_id(
                    &op,
                    &constants,
                    &params,
                    "tup",
                    &self.st.out.graph,
                    Some(table),
                    &mut self.st.roots,
                );
                let mut parent = base.clone();
                let mut n_try = 1usize;
                while let Some(Node::Column { params: prev, .. }) =
                    self.st.out.graph.nodes.get(&Name::Column { table: table.into(), column: parent.clone() })
                    && prev != &params
                {
                    parent = format!("{base}_{n_try}");
                    n_try += 1;
                }
                let is_pos_tuple = matches!(&col.value, Expr::Call { callee, .. }
                    if callee_name(callee)
                        .and_then(|c| self.report.ops.get(c))
                        .and_then(|o| o.symbol.return_type())
                        .is_some_and(|r| r.starts_with("tuple[") || r.starts_with("Tuple[")));
                let pn = Name::Column { table: table.into(), column: parent.clone() };
                self.emit(pn, Node::Column { op, params, constants, store: Store::Unstored }, None);
                for (fi, f) in names.into_iter().enumerate() {
                    let (store, is_tgt) = self.col_store_and_target(logical, f, col.tier);
                    let col_name = if col.tier == Tier::Ephemeral {
                        let h = format!("{parent}_f{fi}");
                        self.st.eph_col.insert((logical.into(), f.into()), h.clone());
                        h
                    } else {
                        f.into()
                    };
                    let field_key = if is_pos_tuple { fi.to_string() } else { f.into() };
                    let node = proj_field_node(&proj, &parent, &field_key, store);
                    let tgt =
                        is_tgt.then(|| Target::Column { table: table.into(), column: col_name.clone() });
                    self.emit(Name::Column { table: table.into(), column: col_name }, node, tgt);
                }
            }
        }
        self.st
            .defined_cols
            .entry(logical.into())
            .or_default()
            .extend(col.pat.bound_names().into_iter().map(str::to_string));
    }

    pub(crate) fn make_op(&self, name: &str, args: &[Arg]) -> OpSpec {
        let s = &self.st;
        build_op_spec(&self.base_dir, self.report, &s.op_decls, &s.tunes, &s.vars.scalars, name, args)
    }

    pub(crate) fn find_over_table(&self, args: &[Arg]) -> Option<String> {
        args.iter().filter(|a| !is_call_opt(a)).find_map(|a| {
            let r = root_ident(&a.value)?;
            (self.report.tables.contains_key(r) || self.report.views.contains(r))
                .then(|| self.resolve_bind(r))
        })
    }

    pub(crate) fn bind_init_params(&mut self, cname: &str, args: &[Arg]) -> (BTreeMap<String, Param>, Key) {
        let sig: Vec<_> =
            self.report.ops.get(cname).map(|o| o.symbol.init_params().to_vec()).unwrap_or_default();
        bind_args_with_sig(&sig, args, |e| self.lower_param(e, None))
    }

    pub(crate) fn bind_params(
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

    fn lower_inline_call(&mut self, cname: &str, args: &[Arg], table: Option<&str>) -> Param {
        let (params, constants) = self.bind_params(cname, args, table);
        let op = self.make_op(cname, args);
        let val_name = crate::lower_hash::structural_call_id(
            &op,
            &constants,
            &params,
            "val",
            &self.st.out.graph,
            table,
            &mut self.st.roots,
        );
        let vn = Name::Value(val_name.clone());
        self.st.out.graph.nodes.entry(vn.clone()).or_insert(Node::Value { op, params, constants });
        if let Some(i) = self.st.cur_item {
            self.st.out.node_origin.entry(vn).or_insert((i, self.st.cur_col));
        }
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
                self.lower_inline_call(&cname, args, table)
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

    pub(crate) fn resolve_bind(&self, name: &str) -> String {
        self.st.eph_bind.get(name).cloned().unwrap_or_else(|| name.to_string())
    }
}
