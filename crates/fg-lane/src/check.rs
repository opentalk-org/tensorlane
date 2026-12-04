//! Static type, shape, column, and deploy-target checker for resolved `.lane` projects.

use crate::ast::{Arg, ColDef, Expr, Item, Lit, Pattern, Span, SqlPart, TableBlock};
use crate::plan::{callee_name, find_arg, fmt_type, is_untyped_dict};
use crate::pyast::{PyField, PyModule, PySymbol, inspect_file, op_key, resolve_py_source};
use crate::{dag::is_ident, resolve::Resolved};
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
    pub op_key: Key,
    pub symbol: PySymbol,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableSchema {
    pub columns: BTreeMap<String, String>,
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
    let mut c = Checker { base_dir: base.into(), strict, report: CheckReport::default(), diags: Vec::new() };
    c.inspect_imports(&resolved.items);
    c.collect_bindings(&resolved.items);
    c.check_refs_and_deploy(&resolved.items);
    (c.report, c.diags)
}

struct Checker {
    base_dir: PathBuf,
    strict: bool,
    report: CheckReport,
    diags: Vec<Diag>,
}

impl Checker {
    fn err(&mut self, span: Span, msg: impl Into<String>) {
        self.diags.push(Diag { span, message: msg.into() });
    }

    fn inspect_imports(&mut self, items: &[Item]) {
        let mut cache: HashMap<PathBuf, PyModule> = HashMap::new();
        for item in items {
            let Item::PyImport { source, items: syms, span } = item else { continue };
            let path = match resolve_py_source(source, &self.base_dir).and_then(|p| {
                if !cache.contains_key(&p) {
                    cache.insert(p.clone(), inspect_file(&p)?);
                }
                Ok(p)
            }) {
                Ok(p) => p,
                Err(e) => {
                    self.err(*span, format!("python import '{source}': {e}"));
                    continue;
                }
            };
            let module = &cache[&path];
            for sym in syms {
                let Some(py_sym) = module.symbols.get(&sym.name) else {
                    if !module.globals.contains_key(&sym.name) {
                        self.err(sym.span, format!("symbol '{}' not found in '{source}'", sym.name));
                    }
                    continue;
                };
                let local = sym.local_name().to_string();
                if let PySymbol::Class(cls) = py_sym
                    && py_sym.is_record()
                {
                    self.report.records.insert(sym.name.clone(), cls.fields.clone());
                    self.report.records.insert(local.clone(), cls.fields.clone());
                } else if self.strict && py_sym.return_type().is_none() {
                    self.err(sym.span, format!("strict mode: op '{local}' missing return type"));
                } else if self.strict && py_sym.return_type().is_some_and(is_untyped_dict) {
                    self.err(
                        sym.span,
                        format!("op '{local}' returns untyped dict/Any; use TypedDict/dataclass or json"),
                    );
                }
                let (op_key, py_name, src, symbol) = (
                    op_key(module, &sym.name).unwrap_or_default(),
                    sym.name.clone(),
                    source.clone(),
                    py_sym.clone(),
                );
                let info = OpInfo { local_name: local.clone(), py_name, source: src, op_key, symbol };
                self.report.ops.insert(local, info);
            }
        }
    }

    fn collect_bindings(&mut self, items: &[Item]) {
        for item in items {
            let Item::Let { pat, value, .. } = item else { continue };
            let names: Vec<String> = pat.bound_names().into_iter().map(str::to_string).collect();
            match value {
                Expr::TableBlock(tb, _) => {
                    let s = self.check_table(&names[0], tb);
                    self.report.tables.insert(names[0].clone(), s);
                }
                Expr::Sql { .. } => self.report.views.extend(names),
                Expr::Actor { .. } => self.report.actors.extend(names),
                Expr::Loop { body, .. } => {
                    self.report.loops.extend(names);
                    self.collect_bindings(body);
                }
                Expr::Call { callee, args, .. } => {
                    if let Some(op) = callee_name(callee).and_then(|n| self.report.ops.get(n).cloned()) {
                        self.check_stream_args(&op, args);
                        if op.symbol.is_generator() {
                            self.report.splits.extend(names);
                            continue;
                        }
                    }
                    self.report.values.extend(names);
                }
                _ => self.report.values.extend(names),
            }
        }
    }

    fn check_table(&mut self, table: &str, tb: &TableBlock) -> TableSchema {
        let mut s = TableSchema { is_editable_root: tb.sources.is_empty(), ..Default::default() };
        s.columns
            .extend(["_id", "_pos", "_job", "_parent", "_call", "_source"].map(|k| (k.into(), "any".into())));
        for f in &tb.fields {
            let ty = fmt_type(&f.ty);
            if self.strict && is_untyped_dict(&ty) {
                self.err(
                    f.span,
                    format!(
                        "field '{table}.{}' uses untyped '{ty}'; use TypedDict/dataclass or json",
                        f.name
                    ),
                );
            }
            s.columns.insert(f.name.clone(), ty);
        }
        for src in &tb.sources {
            match &src.expr {
                Expr::List(..) => _ = s.columns.insert("value".into(), "any".into()),
                Expr::Ident(n, _) => self.inherit_writer(n, &mut s),
                Expr::VersionAt { base, .. } => {
                    if let Expr::Ident(n, _) = base.as_ref() {
                        self.inherit_writer(n, &mut s);
                    } else {
                        s.is_open = true;
                    }
                }
                Expr::Index { base, index, span } => {
                    if let Expr::Ident(b, _) = base.as_ref() {
                        s.writers.push(b.clone());
                    }
                    match index.as_ref() {
                        Expr::Ident(ty, _) if self.report.records.contains_key(ty) => {
                            let fs = &self.report.records[ty];
                            s.columns.extend(fs.iter().map(|f| (f.name.clone(), f.annotation.clone())));
                        }
                        Expr::Ident(ty, sp) => {
                            if !self.report.ops.contains_key(ty) {
                                self.err(*sp, format!("unknown split type '{ty}'"));
                            }
                            s.is_open = true;
                        }
                        Expr::Lit(Lit::Str(_) | Lit::Int(_), _) => s.is_open = true,
                        _ => self.err(*span, "split selector must be a type name, string, or integer"),
                    }
                }
                Expr::Call { callee, args, span } => {
                    let Some(op) = callee_name(callee).and_then(|n| self.report.ops.get(n).cloned()) else {
                        s.is_open = true;
                        continue;
                    };
                    if !op.symbol.is_generator() {
                        self.err(
                            *span,
                            format!("`from {}(...)` expects a generator op (`yield`)", op.local_name),
                        );
                    }
                    self.check_stream_args(&op, args);
                    match op.symbol.return_type().and_then(|r| self.record_fields(r)) {
                        Some(fs) => s.columns.extend(fs.into_iter().map(|f| (f.name, f.annotation))),
                        None => s.is_open = true,
                    }
                }
                _ => s.is_open = true,
            }
        }
        tb.columns.iter().for_each(|c| self.check_col(table, c, &mut s));
        s
    }

    fn inherit_writer(&self, name: &str, s: &mut TableSchema) {
        s.writers.push(name.into());
        match self.report.tables.get(name) {
            Some(up) => {
                s.columns.extend(up.columns.clone());
                s.is_open |= up.is_open;
            }
            None => s.is_open = true,
        }
    }

    fn check_col(&mut self, table: &str, col: &ColDef, s: &mut TableSchema) {
        let op = match &col.value {
            Expr::Call { callee, args, span } => {
                let op = callee_name(callee).and_then(|n| self.report.ops.get(n).cloned());
                if let Some(ref o) = op {
                    if o.symbol.is_generator() {
                        self.err(
                            *span,
                            format!("1->1 column on '{table}' cannot call generator '{}'", o.local_name),
                        );
                    }
                    self.check_stream_args(o, args);
                }
                op
            }
            _ => None,
        };
        match &col.pat {
            Pattern::Ident(n, _) => {
                let ty = op.as_ref().and_then(|o| o.symbol.return_type()).unwrap_or("any");
                s.columns.insert(n.clone(), ty.into());
            }
            Pattern::Typed { name, ty, .. } => _ = s.columns.insert(name.clone(), fmt_type(ty)),
            Pattern::Tuple(pats, span) => {
                let names = col.pat.bound_names();
                if names.iter().copied().collect::<BTreeSet<_>>().len() != names.len() {
                    self.err(*span, format!("duplicate column name in tuple unpack on '{table}'"));
                }
                if let Some(ret) = op.as_ref().and_then(|o| o.symbol.return_type()).map(str::trim) {
                    self.check_unpack_ret(ret, &names, *span);
                }
                for p in pats {
                    match p {
                        Pattern::Typed { name, ty, .. } => _ = s.columns.insert(name.clone(), fmt_type(ty)),
                        Pattern::Ident(n, _) => _ = s.columns.insert(n.clone(), "any".into()),
                        Pattern::Tuple(_, sp) => self.err(*sp, "nested tuple unpack is not supported"),
                    }
                }
            }
        }
    }

    fn check_unpack_ret(&mut self, ret: &str, names: &[&str], span: Span) {
        if matches!(ret, "int" | "str" | "float" | "bool" | "bytes" | "None") {
            self.err(span, format!("cannot unpack scalar return '{ret}' into {} columns", names.len()));
        } else if let Some(fs) = self.report.records.get(ret).cloned() {
            for &n in names.iter().filter(|&&n| !fs.iter().any(|f| f.name == n)) {
                self.err(span, format!("unpacked field '{n}' not found on record '{ret}'"));
            }
        } else if let Some(inner) = ret.strip_prefix("tuple[").and_then(|x| x.strip_suffix(']')) {
            let elems: Vec<&str> = inner.split(',').map(str::trim).collect();
            if !elems.contains(&"...") && elems.len() != names.len() {
                self.err(
                    span,
                    format!("tuple '{ret}' has {} elements, unpack binds {}", elems.len(), names.len()),
                );
            }
        }
    }

    fn check_stream_args(&mut self, op: &OpInfo, args: &[Arg]) {
        let params = op.symbol.params();
        for (i, a) in args.iter().enumerate() {
            let p =
                a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw));
            if p.and_then(|p| p.annotation.as_deref()).is_some_and(is_stream_ann)
                && !matches!(a.value, Expr::Stream { .. })
            {
                let pname = &p.unwrap().name;
                self.err(
                    a.span,
                    format!("parameter '{pname}' of '{}' requires `stream(...)`", op.local_name),
                );
            }
        }
    }

    fn record_fields(&self, ret: &str) -> Option<Vec<PyField>> {
        self.report.records.get(ret.trim()).cloned().or_else(|| {
            let inner = ret.split_once('[')?.1.rsplit_once(']')?.0;
            self.report.records.get(inner.split(',').next()?.trim()).cloned()
        })
    }

    fn check_refs_and_deploy(&mut self, items: &[Item]) {
        for item in items {
            match item {
                Item::Let { value, .. } => self.check_expr(value),
                Item::Tune { targets, args, .. } => {
                    targets.iter().for_each(|t| self.check_target(t, "tune"));
                    if let Some(Expr::Call { callee, args: ba, .. }) =
                        find_arg(args, "batch").map(|a| &a.value)
                        && callee_name(callee) == Some("Batch")
                        && let Some(Expr::Lit(Lit::Str(ex), sp)) = find_arg(ba, "cost").map(|a| &a.value)
                        && (ex.is_empty() || !ex.split('.').all(is_ident))
                    {
                        self.err(*sp, format!("invalid Batch cost expression '{ex}'"));
                    }
                }
                Item::Storage { target, .. } => self.check_target(target, "storage"),
                Item::Worker { args, .. } => {
                    if let Some(Expr::List(xs, _)) = find_arg(args, "ops").map(|a| &a.value) {
                        xs.iter().for_each(|x| self.check_target(x, "worker"));
                    }
                }
                Item::Run { args, .. } => {
                    args.iter().filter(|a| a.name.is_none()).for_each(|a| self.check_target(&a.value, "run"));
                    if let Some(Expr::List(xs, _)) = find_arg(args, "keep").map(|a| &a.value) {
                        xs.iter().for_each(|x| self.check_target(x, "run keep"));
                    }
                }
                _ => {}
            }
        }
    }

    fn check_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Field { base, field, span } => match base.as_ref() {
                Expr::Ident(tbl, _) if self.report.tables.contains_key(tbl) => {
                    let s = &self.report.tables[tbl];
                    if !s.is_open && !s.columns.contains_key(field) {
                        self.err(*span, format!("unknown column '{tbl}.{field}'"));
                    }
                }
                _ => self.check_expr(base),
            },
            Expr::TableBlock(tb, _) => {
                tb.sources.iter().for_each(|s| self.check_expr(&s.expr));
                tb.columns.iter().for_each(|c| self.check_expr(&c.value));
            }
            Expr::Call { callee: a, args, .. }
            | Expr::Actor { callee: a, args, .. }
            | Expr::Stream { target: a, args, .. } => {
                self.check_expr(a);
                args.iter().for_each(|x| self.check_expr(&x.value));
            }
            Expr::Sql { params, parts, .. } => {
                params.iter().for_each(|a| self.check_expr(&a.value));
                parts.iter().for_each(|p| {
                    if let SqlPart::Interp(e) = p {
                        self.check_expr(e)
                    }
                });
            }
            Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| self.check_expr(x)),
            Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| self.check_expr(v)),
            Expr::Index { base: a, index: b, .. } | Expr::BinOp { lhs: a, rhs: b, .. } => {
                self.check_expr(a);
                self.check_expr(b);
            }
            Expr::VersionAt { base, .. } => self.check_expr(base),
            Expr::Loop { body, .. } => self.check_refs_and_deploy(body),
            Expr::Ident(_, _) | Expr::Lit(_, _) => {}
        }
    }

    fn check_target(&mut self, expr: &Expr, kind: &str) {
        match expr {
            Expr::Ident(n, sp) if !self.is_known(n) => self.err(*sp, format!("unknown {kind} target '{n}'")),
            Expr::Field { base, field, span } => {
                let Expr::Ident(root, _) = base.as_ref() else { return };
                match (field.as_str(), self.report.tables.get(root)) {
                    (f, Some(s)) if f != "*" && !s.is_open && !s.columns.contains_key(f) => {
                        self.err(*span, format!("unknown {kind} target column '{root}.{f}'"));
                    }
                    (_, None) if !self.is_known(root) => {
                        self.err(*span, format!("unknown {kind} target '{root}.{field}'"))
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    fn is_known(&self, n: &str) -> bool {
        let r = &self.report;
        r.ops.contains_key(n)
            || r.tables.contains_key(n)
            || [&r.values, &r.actors, &r.views, &r.splits, &r.loops].iter().any(|s| s.contains(n))
    }
}

fn is_stream_ann(ann: &str) -> bool {
    matches!(ann.trim().split('[').next().unwrap_or(""), "Iterator" | "Iterable" | "Generator")
}
