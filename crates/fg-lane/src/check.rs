//! Static type, shape, column, and deploy-target checker for resolved `.lane` projects.
use crate::ast::{Arg, Expr, Item, Span, SqlPart};
pub(crate) use crate::check_lint::{collect_expr_idents, collect_used_idents};
use crate::check_table::infer_lit_ty;
use crate::deploy::check_refs_and_deploy;
use crate::plan::callee_name;
use crate::pyast::{PyField, PyModule, PySymbol};
use crate::resolve::Resolved;
use crate::tvar::check_ext_items;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diag {
    pub span: Span,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpInfo {
    pub local_name: String,
    pub py_name: String,
    pub source: String,
    pub resolved_path: PathBuf,
    pub op_key: Key,
    pub reached: Vec<String>,
    pub symbol: PySymbol,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableSchema {
    pub columns: BTreeMap<String, String>,
    pub col_ops: BTreeMap<String, String>,
    pub is_open: bool,
    pub is_editable_root: bool,
    pub writers: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckReport {
    pub ops: BTreeMap<String, OpInfo>,
    pub records: BTreeMap<String, Vec<PyField>>,
    pub tables: BTreeMap<String, TableSchema>,
    pub values: BTreeSet<String>,
    pub actors: BTreeSet<String>,
    pub views: BTreeSet<String>,
    pub splits: BTreeSet<String>,
    pub loops: BTreeSet<String>,
    pub warnings: Vec<Diag>,
}

/// Statically check a resolved `.lane` project: inspect Python imports, verify op shapes,
/// `table.col` references, tuple unpacks, `split[Type]` selectors, and deploy targets.
pub fn check(resolved: &Resolved, strict: bool) -> Result<CheckReport, Vec<Diag>> {
    let (report, diags) = check_partial(resolved, strict);
    if diags.is_empty() { Ok(report) } else { Err(diags) }
}

/// Like [`check`], but always returns the partial [`CheckReport`] alongside any diagnostics.
pub fn check_partial(resolved: &Resolved, strict: bool) -> (CheckReport, Vec<Diag>) {
    let base = resolved.entry.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut c = Checker {
        base_dir: base.into(),
        strict,
        vars: resolved.vars.scalars.clone(),
        report: CheckReport::default(),
        tlane_types: resolved
            .items
            .iter()
            .filter_map(|i| match i {
                Item::Type(td) => Some(td.name.clone()),
                _ => None,
            })
            .collect(),
        mod_records: BTreeMap::new(),
        py_modules: HashMap::new(),
        py_paths: HashMap::new(),
        py_schema_hashes: BTreeMap::new(),
        root_of: BTreeMap::new(),
        called_ops: Vec::new(),
        diags: resolved.diags.clone(),
    };
    if resolved.files.is_empty() && !resolved.entry.as_os_str().is_empty() {
        check_ext_items(&resolved.entry, &resolved.items, &mut c.diags);
    }
    c.report.values.extend(resolved.vars.scalars.keys().cloned());
    crate::types::register_type_decls(&resolved.items, &mut c.report, &mut c.diags);
    c.inspect_imports(&resolved.items);
    c.check_stale_generated_types(&resolved.items);
    c.collect_bindings(&resolved.items);
    check_refs_and_deploy(&c.report, &resolved.items, &mut c.diags);
    c.check_op_hygiene_warnings(&resolved.items);
    c.check_unused_data_lint(resolved);
    c.check_disjoint_struct_readers(&resolved.items);
    crate::plan::check_sql_hygiene(&resolved.items, strict, &mut c.diags);
    crate::names::check_global_collisions(resolved, &c.report, &mut c.diags);
    c.mod_records.into_iter().for_each(|(k, v)| _ = c.report.records.entry(k).or_insert(v));
    (c.report, c.diags)
}

pub(crate) struct Checker {
    pub(crate) base_dir: PathBuf,
    pub(crate) strict: bool,
    pub(crate) vars: BTreeMap<String, Expr>,
    pub(crate) report: CheckReport,
    pub(crate) tlane_types: BTreeSet<String>,
    pub(crate) mod_records: BTreeMap<String, Vec<PyField>>,
    pub(crate) py_modules: HashMap<String, PyModule>,
    pub(crate) py_paths: HashMap<String, PathBuf>,
    pub(crate) py_schema_hashes: BTreeMap<String, (String, Span)>,
    pub(crate) root_of: BTreeMap<String, String>,
    pub(crate) called_ops: Vec<(OpInfo, Vec<Arg>, Span)>,
    pub(crate) diags: Vec<Diag>,
}

impl Checker {
    pub(crate) fn err(&mut self, span: Span, msg: impl Into<String>) {
        self.diags.push(Diag { span, message: msg.into() });
    }

    pub(crate) fn warn(&mut self, span: Span, msg: impl Into<String>) {
        self.report.warnings.push(Diag { span, message: msg.into() });
    }

    pub(crate) fn resolve_root<'a>(&'a self, mut name: &'a str) -> &'a str {
        let mut seen = BTreeSet::new();
        while let Some(parent) = self.root_of.get(name) {
            if !seen.insert(name) {
                break;
            }
            name = parent.as_str();
        }
        name
    }

    pub(crate) fn sql_single_root(&self, parts: &[SqlPart]) -> Option<String> {
        let up = crate::plan::clean_sql_upper(parts);
        if crate::plan::has_kw(&up, "JOIN")
            || crate::plan::has_kw(&up, "DISTINCT")
            || crate::plan::has_kw(&up, "LIMIT")
            || crate::plan::has_kw_seq(&up, &["GROUP", "BY"])
        {
            return None;
        }
        let (mut raw_refs, mut roots) = (BTreeSet::new(), BTreeSet::new());
        for part in parts {
            let SqlPart::Interp(e) = part else { continue };
            let name = match e {
                Expr::Ident(n, _) => n,
                Expr::VersionAt { base, .. } => match base.as_ref() {
                    Expr::Ident(n, _) => n,
                    _ => return None,
                },
                _ => return None,
            };
            raw_refs.insert(name.as_str());
            roots.insert(self.resolve_root(name).to_string());
        }
        (raw_refs.len() == 1 && roots.len() == 1).then(|| roots.into_iter().next().unwrap())
    }

    fn collect_bindings(&mut self, items: &[Item]) {
        for item in items {
            match item {
                Item::OpDecl { name, value, span } => self.register_op_decl(name, value, *span, false),
                Item::ActorDecl { name, value, span } => self.register_op_decl(name, value, *span, true),
                Item::Let { pat, value, .. } => {
                    let names: Vec<String> = pat.bound_names().into_iter().map(str::to_string).collect();
                    match value {
                        Expr::TableBlock(tb, _) => {
                            let s = self.check_table(&names[0], tb);
                            self.report.tables.insert(names[0].clone(), s);
                        }
                        Expr::Sql { params, parts, .. } => {
                            self.report.views.extend(names.iter().cloned());
                            if let Some(root) = self.sql_single_root(parts)
                                && root != names[0]
                            {
                                self.root_of.insert(names[0].clone(), root);
                            }
                            let recs = self.all_records();
                            if let Ok(cols) = crate::sql_types::infer_sql_schema(
                                params,
                                parts,
                                &self.report.tables,
                                &recs,
                                &self.vars,
                            ) {
                                let mut s = TableSchema { columns: cols, ..Default::default() };
                                s.columns.entry("_id".into()).or_insert_with(|| "str".into());
                                self.propagate_sql_col_ops(params, parts, &recs, &mut s);
                                self.report.tables.insert(names[0].clone(), s);
                            }
                        }
                        Expr::List(xs, _) => {
                            let mut s = TableSchema::default();
                            for (k, v) in xs
                                .iter()
                                .filter_map(|r| match r {
                                    Expr::Record(ps, _) => Some(ps),
                                    _ => None,
                                })
                                .flatten()
                            {
                                s.columns.entry(k.clone()).or_insert_with(|| infer_lit_ty(v).into());
                            }
                            if !s.columns.is_empty() {
                                self.report.tables.insert(names[0].clone(), s);
                            }
                            self.report.values.extend(names);
                        }
                        Expr::Actor { .. } => self.report.actors.extend(names),
                        Expr::Loop { body, .. } => {
                            self.report.loops.extend(names);
                            self.collect_bindings(body);
                        }
                        Expr::Call { callee, args, span } => {
                            if let Some(op) =
                                callee_name(callee).and_then(|n| self.report.ops.get(n).cloned())
                            {
                                self.check_stream_args(&op, args, None, *span);
                                if op.symbol.is_generator() {
                                    self.report.splits.extend(names);
                                    continue;
                                }
                            }
                            self.report.values.extend(names);
                        }
                        Expr::Ident(src, _) => {
                            let dst = &names[0];
                            let root = self.resolve_root(src).to_string();
                            if root != *dst {
                                self.root_of.insert(dst.clone(), root);
                            }
                            if let Some(ts) = self.report.tables.get(src).cloned() {
                                self.report.tables.insert(dst.clone(), ts);
                            }
                            for set in
                                [&mut self.report.views, &mut self.report.splits, &mut self.report.actors]
                            {
                                if set.contains(src) {
                                    set.insert(dst.clone());
                                }
                            }
                            if self.report.values.contains(src) || !self.report.tables.contains_key(src) {
                                self.report.values.insert(dst.clone());
                            }
                        }
                        _ => self.report.values.extend(names),
                    }
                }
                _ => {}
            }
        }
    }

    fn register_op_decl(&mut self, name: &str, value: &Expr, span: Span, is_actor: bool) {
        let kw = if is_actor { "actor" } else { "op" };
        if is_actor {
            self.report.actors.insert(name.into());
        }
        let Some(cname) = callee_name(value) else {
            return self.err(span, format!("{kw} '{name}' must initialize a Python class"));
        };
        let Some(mut info) = self.report.ops.get(cname).cloned() else {
            return self.err(span, format!("unknown {kw} callee '{cname}' in `{kw} {name}`"));
        };
        if matches!(info.symbol, PySymbol::Func(_)) {
            self.err(
                span,
                format!(
                    "{kw} '{name}' must instantiate a stateful Python class, not call function '{cname}'; \
                 expose a plain Python function per implementation and import it directly \
                 (do not wrap ops in a factory or string dispatcher)"
                ),
            );
        }
        if let Expr::Call { args, .. } = value {
            self.check_no_op_args(args, name, true);
        }
        info.local_name = name.into();
        self.report.ops.insert(name.into(), info);
    }

    pub(crate) fn propagate_sql_col_ops(
        &self,
        params: &[Arg],
        parts: &[SqlPart],
        recs: &BTreeMap<String, Vec<PyField>>,
        dst: &mut TableSchema,
    ) {
        let Ok(lineage) =
            crate::sql_types::infer_sql_lineage(params, parts, &self.report.tables, recs, &self.vars)
        else {
            return;
        };
        for (src_tbl, src_col, dst_col) in lineage {
            let label = match self.report.tables.get(&src_tbl).and_then(|t| t.col_ops.get(&src_col)) {
                Some(op) if !op.starts_with("<- ") => format!("<- {src_tbl}.{src_col} ({op})"),
                Some(op) => op.clone(),
                None => format!("<- {src_tbl}.{src_col}"),
            };
            dst.col_ops.entry(dst_col).or_insert(label);
        }
    }

    pub(crate) fn all_records(&self) -> BTreeMap<String, Vec<PyField>> {
        let mut all = self.mod_records.clone();
        all.extend(self.report.records.clone());
        all
    }

    pub(crate) fn record_fields(&self, ret: &str) -> Option<Vec<PyField>> {
        self.report.records.get(ret.trim()).cloned().or_else(|| {
            let inner = ret.split_once('[')?.1.rsplit_once(']')?.0;
            self.report.records.get(inner.split(',').next()?.trim()).cloned()
        })
    }
}
