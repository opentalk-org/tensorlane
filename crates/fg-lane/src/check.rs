//! Static type, shape, column, and deploy-target checker for resolved `.lane` projects.

use crate::ast::{Arg, ColDef, Expr, Item, Lit, Pattern, Span, TableBlock};
use crate::deploy::check_refs_and_deploy;
use crate::plan::{callee_name, fmt_type, is_untyped_dict};
use crate::pyast::{PyField, PyModule, PySymbol, inspect_file, op_key, resolve_py_source};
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
        tlane_types: BTreeSet::new(),
        mod_records: BTreeMap::new(),
        py_modules: HashMap::new(),
        py_paths: HashMap::new(),
        py_schema_hashes: BTreeMap::new(),
        called_ops: Vec::new(),
        diags: resolved.diags.clone(),
    };
    if resolved.files.is_empty() && !resolved.entry.as_os_str().is_empty() {
        check_ext_items(&resolved.entry, &resolved.items, &mut c.diags);
    }
    c.report.values.extend(resolved.vars.scalars.keys().cloned());
    for item in &resolved.items {
        if let Item::Type(td) = item {
            c.tlane_types.insert(td.name.clone());
        }
    }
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
    for (k, v) in c.mod_records {
        c.report.records.entry(k).or_insert(v);
    }
    (c.report, c.diags)
}

struct Checker {
    base_dir: PathBuf,
    strict: bool,
    vars: BTreeMap<String, Expr>,
    report: CheckReport,
    tlane_types: BTreeSet<String>,
    mod_records: BTreeMap<String, Vec<PyField>>,
    py_modules: HashMap<String, PyModule>,
    py_paths: HashMap<String, PathBuf>,
    py_schema_hashes: BTreeMap<String, (String, Span)>,
    called_ops: Vec<(OpInfo, Vec<Arg>, Span)>,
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
                Err(e) => { self.err(*span, format!("python import '{source}': {e}")); continue; }
            };
            let mut type_candidates = Vec::new();
            if let Some(dir) = path.parent() {
                type_candidates.push(dir.join("types.py"));
                if let Some(parent) = dir.parent() {
                    type_candidates.push(parent.join("types.py"));
                }
            }
            for sib in type_candidates.into_iter().filter(|p| p.is_file() && *p != path) {
                if !cache.contains_key(&sib)
                    && let Ok(m) = inspect_file(&sib)
                {
                    cache.insert(sib.clone(), m);
                }
                if let Some(m) = cache.get(&sib) {
                    collect_module_schema_hashes(m, *span, false, &mut self.py_schema_hashes);
                }
            }
            let module = &cache[&path];
            self.py_modules.insert(source.clone(), module.clone());
            self.py_paths.insert(source.clone(), path.clone());
            collect_module_schema_hashes(module, *span, true, &mut self.py_schema_hashes);
            for sym in syms {
                let Some(py_sym) = module.symbols.get(&sym.name) else {
                    if !module.globals.contains_key(&sym.name) {
                        self.err(sym.span, format!("symbol '{}' not found in '{source}'", sym.name));
                    }
                    continue;
                };
                let local = sym.local_name().to_string();
                if let PySymbol::Class(cls) = py_sym
                    && let Some(h) = extract_fg_schema_hash(&cls.source)
                {
                    self.py_schema_hashes.insert(sym.name.clone(), (h, sym.span));
                }
                if let PySymbol::Class(cls) = py_sym && py_sym.is_record() {
                    if !self.tlane_types.contains(&cls.name) {
                        self.err(
                            sym.span,
                            format!(
                                "undeclared custom type '{}' — declare 'type {} {{ ... }}' in .tlane and run 'fg codegen'",
                                cls.name, cls.name
                            ),
                        );
                    }
                    if self.strict {
                        if cls.kind == crate::pyast::PyRecordKind::TypedDict && cls.is_total_false {
                            self.err(
                                sym.span,
                                format!("TypedDict '{}' uses total=False; declare explicit required fields or 'T | None' instead", cls.name),
                            );
                        }
                        for f in &cls.fields {
                            if is_untyped_dict(&f.annotation) {
                                self.err(
                                    sym.span,
                                    format!(
                                        "record '{}' field '{}' uses untyped dict/Any ('{}'); use a typed column or TypedDict/dataclass",
                                        cls.name, f.name, f.annotation
                                    ),
                                );
                            }
                        }
                    }
                } else {
                    if let Some(ty) = py_sym.return_type() {
                        if self.strict && is_untyped_dict(ty) {
                            self.err(sym.span, format!("op '{local}' returns untyped dict/Any; use TypedDict/dataclass or json"));
                        } else {
                            for undecl in crate::types::undeclared_py_types(ty, &self.tlane_types) {
                                self.err(
                                    sym.span,
                                    format!(
                                        "op '{local}' returns undeclared custom type '{undecl}' — declare 'type {undecl} {{ ... }}' in .tlane and run 'fg codegen'"
                                    ),
                                );
                            }
                        }
                    } else if self.strict {
                        self.err(sym.span, format!("strict mode: op '{local}' missing return type"));
                    }
                    for p in py_sym.params() {
                        match p.annotation.as_deref() {
                            None if self.strict => self.err(
                                sym.span,
                                format!("strict mode: op '{local}' parameter '{}' missing type annotation", p.name),
                            ),
                            Some(ty) if self.strict && is_untyped_dict(ty) => self.err(
                                sym.span,
                                format!(
                                    "op '{local}' parameter '{}' uses untyped dict/Any ('{ty}'); use typed columns or TypedDict/dataclass",
                                    p.name
                                ),
                            ),
                            Some(ty) => {
                                for undecl in crate::types::undeclared_py_types(ty, &self.tlane_types) {
                                    self.err(
                                        sym.span,
                                        format!(
                                            "op '{local}' parameter '{}' uses undeclared custom type '{undecl}' — declare 'type {undecl} {{ ... }}' in .tlane and run 'fg codegen'",
                                            p.name
                                        ),
                                    );
                                }
                            }
                            None => {}
                        }
                    }
                }
                let (key, reached) = crate::pyast::op_key_for_path(&path, &sym.name)
                    .unwrap_or_else(|| (op_key(module, &sym.name).unwrap_or_default(), Vec::new()));
                let info = OpInfo {
                    local_name: local.clone(),
                    py_name: sym.name.clone(),
                    source: source.clone(),
                    resolved_path: path.clone(),
                    op_key: key,
                    reached,
                    symbol: py_sym.clone(),
                };
                self.report.ops.insert(local, info);
            }
        }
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
                            let recs = self.all_records();
                            if let Ok(cols) = crate::sql_types::infer_sql_schema(params, parts, &self.report.tables, &recs, &self.vars) {
                                let mut s = TableSchema { columns: cols, ..Default::default() };
                                s.columns.entry("_id".into()).or_insert_with(|| "str".into());
                                self.propagate_sql_col_ops(params, parts, &recs, &mut s);
                                self.report.tables.insert(names[0].clone(), s);
                            }
                        }
                        Expr::List(xs, _) => {
                            let mut s = TableSchema::default();
                            for row in xs {
                                if let Expr::Record(pairs, _) = row {
                                    for (k, v) in pairs {
                                        s.columns.entry(k.clone()).or_insert_with(|| infer_lit_ty(v).into());
                                    }
                                }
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
                            if let Some(ts) = self.report.tables.get(src).cloned() {
                                self.report.tables.insert(dst.clone(), ts);
                            }
                            if self.report.views.contains(src) {
                                self.report.views.insert(dst.clone());
                            }
                            if self.report.splits.contains(src) {
                                self.report.splits.insert(dst.clone());
                            }
                            if self.report.actors.contains(src) {
                                self.report.actors.insert(dst.clone());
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
        if is_actor { self.report.actors.insert(name.into()); }
        let Some(cname) = callee_name(value) else {
            return self.err(span, format!("{kw} '{name}' must initialize a Python class"));
        };
        let Some(mut info) = self.report.ops.get(cname).cloned() else {
            return self.err(span, format!("unknown {kw} callee '{cname}' in `{kw} {name}`"));
        };
        if matches!(info.symbol, crate::pyast::PySymbol::Func(_)) {
            self.err(span, format!(
                "{kw} '{name}' must instantiate a stateful Python class, not call function '{cname}'; \
                 expose a plain Python function per implementation and import it directly \
                 (do not wrap ops in a factory or string dispatcher)"
            ));
        }
        if let Expr::Call { args, .. } = value { self.check_no_op_args(args, name, true); }
        info.local_name = name.into();
        self.report.ops.insert(name.into(), info);
    }

    fn check_table(&mut self, table: &str, tb: &TableBlock) -> TableSchema {
        let mut s = TableSchema { is_editable_root: tb.sources.is_empty(), ..Default::default() };
        s.columns
            .extend(["_id", "_pos", "_job", "_parent", "_call", "_source"].map(|k| (k.into(), "any".into())));
        for f in &tb.fields {
            let ty = fmt_type(&f.ty);
            if self.strict && is_untyped_dict(&ty) {
                self.err(f.span, format!("field '{table}.{}' uses untyped '{ty}'; use TypedDict/dataclass or json", f.name));
            }
            s.columns.insert(f.name.clone(), ty);
        }
        let mut src_schemas: Vec<(String, Span, BTreeMap<String, String>)> = Vec::new();
        for src in &tb.sources {
            match &src.expr {
                Expr::List(..) => _ = s.columns.insert("value".into(), "any".into()),
                Expr::Ident(n, _) => {
                    if let Some(up) = self.report.tables.get(n) && !up.is_open {
                        src_schemas.push((n.clone(), src.span, up.columns.clone()));
                    }
                    self.inherit_writer(n, &mut s);
                }
                Expr::VersionAt { base, .. } => {
                    if let Expr::Ident(n, _) = base.as_ref() {
                        if let Some(up) = self.report.tables.get(n) && !up.is_open {
                            src_schemas.push((n.clone(), src.span, up.columns.clone()));
                        }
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
                            let cols: BTreeMap<String, String> =
                                fs.iter().map(|f| (f.name.clone(), f.annotation.clone())).collect();
                            src_schemas.push((ty.clone(), src.span, cols.clone()));
                            s.columns.extend(cols);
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
                    let is_1_to_n = op.symbol.is_generator()
                        || op.symbol.return_type().is_some_and(|r| {
                            r.starts_with("list[") || r.starts_with("Iterator[") || r.starts_with("Iterable[")
                        });
                    if !is_1_to_n {
                        self.err(*span, format!("`from {}(...)` expects a generator op (`yield` or `list[...]`)", op.local_name));
                    }
                    self.check_stream_args(&op, args, None, *span);
                    match op.symbol.return_type().and_then(|r| self.record_fields(r)) {
                        Some(fs) => {
                            let cols: BTreeMap<String, String> =
                                fs.into_iter().map(|f| (f.name, f.annotation)).collect();
                            src_schemas.push((op.local_name.clone(), src.span, cols.clone()));
                            s.columns.extend(cols);
                        }
                        None => s.is_open = true,
                    }
                }
                Expr::Sql { params, parts, .. } => {
                    let recs = self.all_records();
                    match crate::sql_types::infer_sql_schema(params, parts, &self.report.tables, &recs, &self.vars) {
                        Ok(cols) => {
                            src_schemas.push(("sql".into(), src.span, cols.clone()));
                            s.columns.extend(cols);
                            self.propagate_sql_col_ops(params, parts, &recs, &mut s);
                        }
                        Err(_) => s.is_open = true,
                    }
                }
                Expr::Field { .. } => {
                    if let Some(p) = crate::plan::expr_path(&src.expr) {
                        let leaf = p.rsplit('.').next().unwrap_or(&p);
                        if self.report.tables.contains_key(&p) {
                            if !self.report.tables[&p].is_open {
                                src_schemas.push((p.clone(), src.span, self.report.tables[&p].columns.clone()));
                            }
                            self.inherit_writer(&p, &mut s);
                        } else if self.report.tables.contains_key(leaf) {
                            if !self.report.tables[leaf].is_open {
                                src_schemas.push((leaf.into(), src.span, self.report.tables[leaf].columns.clone()));
                            }
                            self.inherit_writer(leaf, &mut s);
                        } else {
                            s.is_open = true;
                        }
                    } else {
                        s.is_open = true;
                    }
                }
                _ => s.is_open = true,
            }
        }
        if tb.sources.len() > 1 && (self.strict || !tb.fields.is_empty()) {
            self.check_multi_writer_alignment(table, tb, &src_schemas);
        }
        for row in &tb.inline_rows {
            if let Expr::Record(pairs, _) = row {
                for (k, v) in pairs {
                    s.columns.entry(k.clone()).or_insert_with(|| infer_lit_ty(v).into());
                }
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

    fn check_multi_writer_alignment(
        &mut self,
        table: &str,
        tb: &TableBlock,
        src_schemas: &[(String, Span, BTreeMap<String, String>)],
    ) {
        let is_sys = |c: &str| c.starts_with('_') || c == "id";
        if !tb.fields.is_empty() {
            let expected: Vec<PyField> = tb
                .fields
                .iter()
                .filter(|f| !is_sys(&f.name))
                .map(|f| PyField { name: f.name.clone(), annotation: fmt_type(&f.ty) })
                .collect();
            for (src_name, src_span, cols) in src_schemas {
                let actual: Vec<PyField> = cols
                    .iter()
                    .filter(|(k, _)| !is_sys(k))
                    .map(|(k, v)| PyField { name: k.clone(), annotation: v.clone() })
                    .collect();
                if let Err(errs) = crate::types::check_structural_compat(&actual, &expected) {
                    for e in errs {
                        self.err(*src_span, format!("multi-writer table '{table}': source '{src_name}': {e}"));
                    }
                }
            }
            return;
        }
        if src_schemas.len() < 2 {
            return;
        }
        let (ref_name, _, ref_cols) = &src_schemas[0];
        let ref_set: BTreeSet<&str> = ref_cols.keys().map(String::as_str).filter(|c| !is_sys(c)).collect();
        for (src_name, src_span, cols) in &src_schemas[1..] {
            let cur_set: BTreeSet<&str> = cols.keys().map(String::as_str).filter(|c| !is_sys(c)).collect();
            let missing: Vec<&str> = ref_set.difference(&cur_set).copied().collect();
            let extra: Vec<&str> = cur_set.difference(&ref_set).copied().collect();
            if !missing.is_empty() || !extra.is_empty() {
                let mut parts = Vec::new();
                if !missing.is_empty() {
                    parts.push(format!("missing: {}", missing.join(", ")));
                }
                if !extra.is_empty() {
                    parts.push(format!("extra: {}", extra.join(", ")));
                }
                self.err(
                    *src_span,
                    format!(
                        "multi-writer table '{table}': source '{src_name}' schema mismatch vs '{ref_name}' ({}) — align columns in SQL or declare an explicit 'type Name {{ ... }}' schema with optional 'T?' fields",
                        parts.join("; ")
                    ),
                );
            }
            for col in ref_set.intersection(&cur_set) {
                let (ref_ty, cur_ty) = (&ref_cols[*col], &cols[*col]);
                if !crate::types::types_compatible(cur_ty, ref_ty) && !crate::types::types_compatible(ref_ty, cur_ty) {
                    self.err(
                        *src_span,
                        format!(
                            "multi-writer table '{table}': source '{src_name}' column '{col}' has type '{cur_ty}', incompatible with '{ref_name}' ('{ref_ty}') — align types in SQL or declare an explicit 'type Name {{ ... }}' schema"
                        ),
                    );
                }
            }
        }
    }

    fn check_col(&mut self, table: &str, col: &ColDef, s: &mut TableSchema) {
        let op = match &col.value {
            Expr::Call { callee, args, span } => {
                let op = callee_name(callee).and_then(|n| self.report.ops.get(n).cloned());
                if let Some(ref o) = op {
                    if o.symbol.is_generator() {
                        self.err(*span, format!("1->1 column on '{table}' cannot call generator '{}'", o.local_name));
                    }
                    self.check_stream_args(o, args, Some((table, s)), *span);
                }
                op
            }
            _ => None,
        };
        match &col.pat {
            Pattern::Ident(n, _) => {
                let raw = op.as_ref().and_then(|o| o.symbol.return_type()).unwrap_or("any");
                let ty = unwrap_batch_ret(raw);
                s.columns.insert(n.clone(), ty.into());
                if let Some(ref o) = op {
                    s.col_ops.insert(n.clone(), format!("{} {}(...)", tier_str(col.tier), o.local_name));
                }
            }
            Pattern::Typed { name, ty, .. } => {
                s.columns.insert(name.clone(), fmt_type(ty));
                if let Some(ref o) = op {
                    s.col_ops.insert(name.clone(), format!("{} {}(...)", tier_str(col.tier), o.local_name));
                }
            }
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

    fn check_stream_args(&mut self, op: &OpInfo, args: &[Arg], cur: Option<(&str, &TableSchema)>, call_span: Span) {
        self.called_ops.push((op.clone(), args.to_vec(), call_span));
        self.check_no_op_args(args, &op.local_name, false);
        let params = op.symbol.params();
        for (i, a) in args.iter().enumerate() {
            let p =
                a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw));
            let needs_stream = p.and_then(|p| p.annotation.as_deref()).is_some_and(is_stream_ann);
            if needs_stream && !matches!(a.value, Expr::Stream { .. }) {
                let pname = &p.unwrap().name;
                self.err(a.span, format!("parameter '{pname}' of '{}' requires `stream(...)`", op.local_name));
            } else if let Expr::Ident(tbl, sp) = &a.value
                && (cur.is_some_and(|(n, _)| n == tbl) || self.report.tables.contains_key(tbl))
            {
                self.err(
                    *sp,
                    format!(
                        "cannot pass whole table '{tbl}' to '{}' — pass only the specific columns it reads (e.g. `{tbl}.col`) so unused columns do not pollute the cache key",
                        op.local_name
                    ),
                );
            }
        }
        crate::types::check_call_structural(&self.report, &self.mod_records, cur, op, args, &mut self.diags);
    }

    fn check_no_op_args(&mut self, args: &[Arg], target: &str, in_init: bool) {
        for a in args { self.check_expr_no_op(&a.value, target, in_init); }
    }

    fn check_expr_no_op(&mut self, e: &Expr, target: &str, in_init: bool) {
        match e {
            Expr::Ident(id, sp)
                if self.report.ops.contains_key(id)
                    && !self.report.tables.contains_key(id)
                    && !self.report.views.contains(id)
                    && !self.report.values.contains(id) =>
            {
                self.err(*sp, format!(
                    "cannot pass Python op '{id}' as an argument to '{target}'; \
                     expose a plain Python function per implementation and import it directly \
                     (do not use a factory or string dispatcher)"
                ));
            }
            Expr::Stream { span, .. } if in_init => {
                self.err(*span, format!("cannot pass `stream(...)` inside op init arguments of '{target}'"));
            }
            Expr::Call { callee, args, span } => {
                match callee_name(callee) {
                    Some("secret" | "env") => {}
                    Some(cname) if self.report.ops.contains_key(cname) => {
                        let inline_op = self.report.ops[cname].clone();
                        if inline_op.symbol.is_generator() || self.report.actors.contains(cname) {
                            self.err(
                                *span,
                                format!("generator/actor op '{cname}' cannot be called inline inside arguments of '{target}'"),
                            );
                        } else {
                            self.called_ops.push((inline_op, args.clone(), *span));
                            self.check_no_op_args(args, cname, in_init);
                        }
                    }
                    other => {
                        let label = other.unwrap_or("<expr>");
                        self.err(
                            *span,
                            format!("call '{label}(...)' inside arguments of '{target}' cannot be lowered (unknown op)"),
                        );
                    }
                }
            }
            Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| self.check_expr_no_op(x, target, in_init)),
            Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| self.check_expr_no_op(v, target, in_init)),
            _ => {}
        }
    }

    fn propagate_sql_col_ops(
        &self,
        params: &[Arg],
        parts: &[crate::ast::SqlPart],
        recs: &BTreeMap<String, Vec<PyField>>,
        dst: &mut TableSchema,
    ) {
        let Ok(lineage) = crate::sql_types::infer_sql_lineage(params, parts, &self.report.tables, recs, &self.vars) else {
            return;
        };
        for (src_tbl, src_col, dst_col) in lineage {
            let upstream = self
                .report
                .tables
                .get(&src_tbl)
                .and_then(|t| t.col_ops.get(&src_col));
            let label = match upstream {
                Some(op) if !op.starts_with("<- ") => format!("<- {src_tbl}.{src_col} ({op})"),
                Some(op) => op.clone(),
                None => format!("<- {src_tbl}.{src_col}"),
            };
            dst.col_ops.entry(dst_col).or_insert(label);
        }
    }

    fn all_records(&self) -> BTreeMap<String, Vec<PyField>> {
        let mut all = self.mod_records.clone();
        all.extend(self.report.records.clone());
        all
    }

    fn record_fields(&self, ret: &str) -> Option<Vec<PyField>> {
        self.report.records.get(ret.trim()).cloned().or_else(|| {
            let inner = ret.split_once('[')?.1.rsplit_once(']')?.0;
            self.report.records.get(inner.split(',').next()?.trim()).cloned()
        })
    }

    fn check_stale_generated_types(&mut self, items: &[Item]) {
        let manifest = crate::manifest::FgManifest::load(&self.base_dir);
        let root = manifest.root.as_deref().unwrap_or(&self.base_dir);
        for cg in &manifest.codegen {
            if cg.out.is_empty() {
                continue;
            }
            let out_file = if Path::new(&cg.out).is_absolute() { PathBuf::from(&cg.out) } else { root.join(&cg.out) };
            if out_file.is_file()
                && let Ok(m) = inspect_file(&out_file)
            {
                collect_module_schema_hashes(&m, Span::default(), false, &mut self.py_schema_hashes);
            }
        }
        for item in items {
            if let Item::Type(td) = item
                && let crate::ast::TypeBody::Record(fields) = &td.body
                && let Some((actual, span)) = self.py_schema_hashes.get(&td.name).cloned()
            {
                let expected = crate::codegen::schema_hash(fields);
                if actual != expected {
                    let report_span = if span.line > 0 { span } else { td.span };
                    self.err(report_span, format!("stale generated type '{}' — run 'fg codegen' to refresh", td.name));
                }
            }
        }
    }

    fn check_op_hygiene_warnings(&mut self, items: &[Item]) {
        let mut warned_cache: BTreeSet<String> = BTreeSet::new();
        let mut warned_sys_path: BTreeSet<String> = BTreeSet::new();
        for (op, _args, call_span) in &self.called_ops {
            let module = self.py_modules.get(&op.source);
            let sources = collect_op_and_helper_sources(op, module);
            let (mut uses_cache, mut mutates_sys) = (false, false);
            for src in sources {
                let clean = strip_py_comments_and_strings(src);
                uses_cache |= has_cache_decorator(&clean);
                mutates_sys |= has_sys_path_mutation(&clean);
                if uses_cache && mutates_sys {
                    break;
                }
            }
            if uses_cache && warned_cache.insert(op.local_name.clone()) {
                self.report.warnings.push(Diag {
                    span: *call_span,
                    message: format!(
                        "op '{}' uses @cache/@lru_cache — use a stateful op class (__init__ + __call__) so Fieldgraph manages lifecycle and VRAM",
                        op.local_name
                    ),
                });
            }
            if mutates_sys && warned_sys_path.insert(op.local_name.clone()) {
                self.report.warnings.push(Diag {
                    span: *call_span,
                    message: format!(
                        "op '{}' mutates sys.path/sys.modules at runtime — declare dependencies in the file's PEP 723 '# /// script' header instead",
                        op.local_name
                    ),
                });
            }
        }
        let mut warned_records: BTreeSet<String> = BTreeSet::new();
        for item in items {
            let Item::PyImport { source, items: syms, span } = item else { continue };
            let Some(module) = self.py_modules.get(source) else { continue };
            for sym in syms {
                if let Some(py_sym @ PySymbol::Class(cls)) = module.symbols.get(&sym.name)
                    && py_sym.is_record()
                    && has_status_and_error(&cls.fields)
                    && warned_records.insert(cls.name.clone())
                {
                    self.report.warnings.push(Diag {
                        span: sym.span,
                        message: format!(
                            "record '{}' embeds status/error fields — filter invalid rows in SQL and let real errors raise into fg.errors",
                            cls.name
                        ),
                    });
                }
            }
            for py_sym in module.symbols.values() {
                if let PySymbol::Class(cls) = py_sym
                    && py_sym.is_record()
                    && has_status_and_error(&cls.fields)
                    && warned_records.insert(cls.name.clone())
                {
                    self.report.warnings.push(Diag {
                        span: *span,
                        message: format!(
                            "record '{}' embeds status/error fields — filter invalid rows in SQL and let real errors raise into fg.errors",
                            cls.name
                        ),
                    });
                }
            }
        }
    }

    fn check_unused_data_lint(&mut self, resolved: &Resolved) {
        let mut warned_unused: BTreeSet<(String, String)> = BTreeSet::new();
        let mut py_cache: HashMap<PathBuf, (PyModule, String)> = HashMap::new();
        let calls = std::mem::take(&mut self.called_ops);
        for (op, args, call_span) in calls {
            let Some(func) = op.symbol.as_callable() else { continue };
            let clean_body = strip_py_comments_and_strings(&py_func_body(&func.source));
            if clean_body.trim() != "..." {
                for p in &func.params {
                    let pname = p.name.trim_start_matches('*');
                    if pname.is_empty() || pname == "self" || pname == "cls" || pname.starts_with('_') {
                        continue;
                    }
                    if !ident_used_in_py(&clean_body, pname)
                        && warned_unused.insert((op.local_name.clone(), pname.to_string()))
                    {
                        self.report.warnings.push(Diag {
                            span: call_span,
                            message: format!(
                                "unused parameter '{pname}' in op '{}' — prefix with '_' if intentional",
                                op.local_name
                            ),
                        });
                    }
                }
            }
            let module = self.py_modules.get(&op.source);
            let py_path = self.py_paths.get(&op.source).map(PathBuf::as_path);
            for (i, a) in args.iter().enumerate() {
                let Expr::Ident(tbl, _) = &a.value else { continue };
                let Some(ts) = self.report.tables.get(tbl) else { continue };
                let non_sys = ts.columns.keys().filter(|c| !c.starts_with('_')).count();
                if non_sys < 8 {
                    continue;
                }
                let param = a
                    .name
                    .as_deref()
                    .map_or_else(|| func.params.get(i), |kw| func.params.iter().find(|p| p.name == kw));
                let Some(param) = param else { continue };
                let pname = param.name.trim_start_matches('*');
                if pname.is_empty() || pname == "self" || pname == "cls" || pname.starts_with('_') {
                    continue;
                }
                let mut usage = RowUsage::default();
                let mut visited = BTreeSet::from([(func.name.clone(), pname.to_string())]);
                analyze_row_param(
                    &clean_body,
                    pname,
                    module,
                    py_path,
                    &self.base_dir,
                    0,
                    &mut py_cache,
                    &mut visited,
                    &mut usage,
                );
                if usage.uses_dynamic {
                    self.report.warnings.push(Diag {
                        span: a.span,
                        message: format!(
                            "avoid dynamic getattr/vars/fields on row parameter '{pname}' in op '{}'",
                            op.local_name
                        ),
                    });
                } else if !usage.uses_asdict
                    && !usage.escaped
                    && !usage.accessed_fields.is_empty()
                    && usage.accessed_fields.len() <= 4
                {
                    let fields: Vec<&str> = usage.accessed_fields.iter().map(String::as_str).collect();
                    self.report.warnings.push(Diag {
                        span: a.span,
                        message: format!(
                            "op '{}' takes whole row '{tbl}' ({non_sys} cols) but only reads {} — pass explicit columns instead",
                            op.local_name,
                            fields.join(", ")
                        ),
                    });
                }
            }
        }
        check_unused_tlane_bindings(resolved, &mut self.report.warnings);
    }

    fn check_disjoint_struct_readers(&mut self, items: &[Item]) {
        // (table, col) -> (consumer_name -> accessed fields)
        let mut reads: BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>> = BTreeMap::new();
        let mut col_spans: BTreeMap<(String, String), Span> = BTreeMap::new();
        collect_struct_field_reads(items, &self.report.tables, &mut reads, &mut col_spans);

        for ((tbl, col), consumers) in reads {
            let Some(ty_raw) = self.report.tables.get(&tbl).and_then(|t| t.columns.get(&col)) else { continue };
            let ty_name = ty_raw.trim().trim_end_matches('?').trim_end_matches("| None").trim();
            let Some(fields) = self.report.records.get(ty_name) else { continue };
            if fields.len() < 2 {
                continue;
            }
            let valid: BTreeSet<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            let filtered: Vec<(&String, BTreeSet<&str>)> = consumers
                .iter()
                .map(|(c, fs)| (c, fs.iter().map(String::as_str).filter(|f| valid.contains(f)).collect::<BTreeSet<_>>()))
                .filter(|(_, fs)| !fs.is_empty() && fs.len() < valid.len())
                .collect();
            'pair: for i in 0..filtered.len() {
                for j in (i + 1)..filtered.len() {
                    if filtered[i].1.is_disjoint(&filtered[j].1) {
                        let f1: Vec<&str> = filtered[i].1.iter().copied().collect();
                        let f2: Vec<&str> = filtered[j].1.iter().copied().collect();
                        let span = col_spans.get(&(tbl.clone(), col.clone())).copied().unwrap_or_default();
                        self.report.warnings.push(Diag {
                            span,
                            message: format!(
                                "column '{tbl}.{col}' (type '{ty_name}') has disjoint field readers ('{}' reads {{{}}} vs '{}' reads {{{}}}) — split into sibling table columns so each consumer only hashes and reads what it needs",
                                filtered[i].0,
                                f1.join(", "),
                                filtered[j].0,
                                f2.join(", "),
                            ),
                        });
                        break 'pair;
                    }
                }
            }
        }
    }
}

fn collect_struct_field_reads(
    items: &[Item],
    tables: &BTreeMap<String, TableSchema>,
    reads: &mut BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>>,
    col_spans: &mut BTreeMap<(String, String), Span>,
) {
    for item in items {
        let Item::Let { pat, value, .. } = item else { continue };
        let names = pat.bound_names();
        let owner = names.first().copied().unwrap_or("_");
        match value {
            Expr::TableBlock(tb, _) => {
                let single_from = match tb.sources.as_slice() {
                    [crate::ast::FromSource { expr: Expr::Ident(t, _), .. }] => Some(t.as_str()),
                    _ => None,
                };
                for f in &tb.fields {
                    col_spans.entry((owner.to_string(), f.name.clone())).or_insert(f.span);
                }
                for c in &tb.columns {
                    let cname = c.pat.bound_names().first().copied().unwrap_or("_");
                    col_spans.entry((owner.to_string(), cname.to_string())).or_insert(c.span);
                    let consumer = format!("{owner}.{cname}");
                    collect_expr_field_reads(&c.value, single_from, owner, tables, &consumer, reads);
                }
            }
            Expr::Sql { parts, .. } => {
                collect_sql_field_reads(parts, owner, tables, reads);
            }
            Expr::Loop { body, .. } => collect_struct_field_reads(body, tables, reads, col_spans),
            other => collect_expr_field_reads(other, None, owner, tables, owner, reads),
        }
    }
}

fn collect_expr_field_reads(
    expr: &Expr,
    single_from: Option<&str>,
    self_tbl: &str,
    tables: &BTreeMap<String, TableSchema>,
    consumer: &str,
    reads: &mut BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>>,
) {
    match expr {
        Expr::Field { base: inner, field, .. } => {
            if let Expr::Field { base, field: col, .. } = inner.as_ref()
                && let Expr::Ident(tbl, _) = base.as_ref()
                && tables.contains_key(tbl)
            {
                reads
                    .entry((tbl.clone(), col.clone()))
                    .or_default()
                    .entry(consumer.to_string())
                    .or_default()
                    .insert(field.clone());
                return;
            }
            if let Expr::Ident(col, _) = inner.as_ref() {
                let target_tbl = if tables.get(self_tbl).is_some_and(|t| t.columns.contains_key(col)) {
                    Some(self_tbl)
                } else {
                    single_from.filter(|t| tables.get(*t).is_some_and(|s| s.columns.contains_key(col)))
                };
                if let Some(tbl) = target_tbl {
                    reads
                        .entry((tbl.to_string(), col.clone()))
                        .or_default()
                        .entry(consumer.to_string())
                        .or_default()
                        .insert(field.clone());
                    return;
                }
            }
            collect_expr_field_reads(inner, single_from, self_tbl, tables, consumer, reads);
        }
        Expr::Call { callee, args, .. } => {
            collect_expr_field_reads(callee, single_from, self_tbl, tables, consumer, reads);
            for a in args {
                collect_expr_field_reads(&a.value, single_from, self_tbl, tables, consumer, reads);
            }
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => {
            xs.iter().for_each(|x| collect_expr_field_reads(x, single_from, self_tbl, tables, consumer, reads));
        }
        Expr::Record(xs, _) => {
            xs.iter().for_each(|(_, v)| collect_expr_field_reads(v, single_from, self_tbl, tables, consumer, reads));
        }
        Expr::BinOp { lhs: a, rhs: b, .. } => {
            collect_expr_field_reads(a, single_from, self_tbl, tables, consumer, reads);
            collect_expr_field_reads(b, single_from, self_tbl, tables, consumer, reads);
        }
        Expr::Index { base: a, index: b, .. } => {
            collect_expr_field_reads(a, single_from, self_tbl, tables, consumer, reads);
            collect_expr_field_reads(b, single_from, self_tbl, tables, consumer, reads);
        }
        _ => {}
    }
}

fn collect_sql_field_reads(
    parts: &[crate::ast::SqlPart],
    consumer: &str,
    tables: &BTreeMap<String, TableSchema>,
    reads: &mut BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>>,
) {
    let mut aliases: BTreeMap<String, String> = BTreeMap::new();
    let mut full_sql = String::new();
    for (idx, part) in parts.iter().enumerate() {
        match part {
            crate::ast::SqlPart::Text(s) => full_sql.push_str(s),
            crate::ast::SqlPart::Interp(expr) => {
                if let Expr::Ident(tbl, _) = expr
                    && tables.contains_key(tbl)
                {
                    // Check next literal for optional `[AS] <alias>`
                    if let Some(crate::ast::SqlPart::Text(next)) = parts.get(idx + 1) {
                        let mut toks = next.split_whitespace();
                        if let Some(first) = toks.next() {
                            let cand = if first.eq_ignore_ascii_case("AS") { toks.next() } else { Some(first) };
                            if let Some(a) = cand {
                                let a = a.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_');
                                let kw = matches!(
                                    a.to_ascii_uppercase().as_str(),
                                    "" | "ON" | "WHERE" | "JOIN" | "LEFT" | "RIGHT" | "INNER" | "OUTER" | "CROSS"
                                        | "GROUP" | "ORDER" | "LIMIT" | "HAVING" | "UNION" | "SELECT" | "FROM"
                                );
                                if !kw {
                                    aliases.insert(a.to_string(), tbl.clone());
                                }
                            }
                        }
                    }
                    aliases.entry(tbl.clone()).or_insert_with(|| tbl.clone());
                    full_sql.push_str(tbl);
                }
            }
        }
    }
    if aliases.is_empty() {
        return;
    }
    // Scan for `<alias>.<col>.<field>` tokens outside single-quoted SQL strings.
    let bytes = full_sql.as_bytes();
    let mut i = 0;
    let mut in_sq = false;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            in_sq = !in_sq;
            i += 1;
            continue;
        }
        if !in_sq && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.') {
                i += 1;
            }
            let segs: Vec<&str> = full_sql[start..i].split('.').collect();
            if segs.len() >= 3
                && let Some(tbl) = aliases.get(segs[0])
            {
                reads
                    .entry((tbl.clone(), segs[1].to_string()))
                    .or_default()
                    .entry(consumer.to_string())
                    .or_default()
                    .insert(segs[2].to_string());
            }
        } else {
            i += 1;
        }
    }
}

#[derive(Default)]
struct RowUsage {
    accessed_fields: BTreeSet<String>,
    uses_asdict: bool,
    uses_dynamic: bool,
    escaped: bool,
}

fn collect_module_schema_hashes(
    module: &PyModule,
    span: Span,
    overwrite: bool,
    out: &mut BTreeMap<String, (String, Span)>,
) {
    let mut insert = |name: String, hash: String| {
        if overwrite {
            out.insert(name, (hash, span));
        } else {
            out.entry(name).or_insert((hash, span));
        }
    };
    for (name, sym) in &module.symbols {
        if let PySymbol::Class(cls) = sym
            && let Some(h) = extract_fg_schema_hash(&cls.source)
        {
            insert(name.clone(), h);
        }
    }
    for (k, v) in &module.globals {
        if let Some(type_name) = k.strip_prefix("_FG_SCHEMA_HASH_")
            && let Some((_, rhs)) = v.split_once('=')
        {
            let val = rhs.trim();
            if let Some(h) = val
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| val.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
            {
                insert(type_name.to_string(), h.to_string());
            }
        }
    }
}

fn extract_fg_schema_hash(source: &str) -> Option<String> {
    for line in source.lines() {
        let stripped = crate::dag::strip_py_line(line, false);
        let t = stripped.trim();
        if let Some(rest) = t.strip_prefix("__fg_schema_hash__")
            && rest.starts_with(|c: char| c.is_whitespace() || c == ':' || c == '=')
            && let Some((_, rhs)) = rest.split_once('=')
        {
            let v = rhs.trim();
            if let Some(s) = v
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
            {
                return Some(s.to_string());
            }
        }
    }
    None
}

fn py_func_body(source: &str) -> String {
    let (mut in_header, mut past_header, mut depth, mut out) = (false, false, 0i32, String::new());
    for line in source.lines() {
        if past_header {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        let trimmed = line.trim_start();
        if !in_header {
            if trimmed.starts_with("def ") || trimmed.starts_with("async def ") {
                in_header = true;
            } else {
                continue;
            }
        }
        let (mut q, mut esc) = (0u8, false);
        for (idx, ch) in line.char_indices() {
            if q != 0 {
                if esc {
                    esc = false;
                } else if ch == '\\' {
                    esc = true;
                } else if ch.is_ascii() && ch as u8 == q {
                    q = 0;
                }
                continue;
            }
            if ch == '#' {
                break;
            }
            if ch == '\'' || ch == '"' {
                q = ch as u8;
                continue;
            }
            if ch == ':' && depth == 0 {
                past_header = true;
                out.push_str(&line[idx + 1..]);
                out.push('\n');
                break;
            }
            depth += crate::dag::brace_delta(ch);
        }
    }
    out
}

fn strip_py_comments_and_strings(src: &str) -> String {
    let b = src.as_bytes();
    let (mut out, mut i) = (String::with_capacity(src.len()), 0);
    while i < b.len() {
        if b[i] == b'#' {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b[i] == b'\'' || b[i] == b'"' {
            let is_f = has_f_prefix(b, i);
            let q = b[i];
            let triple = i + 2 < b.len() && b[i + 1] == q && b[i + 2] == q;
            i += if triple { 3 } else { 1 };
            out.push(' ');
            let mut brace = 0usize;
            while i < b.len() {
                if b[i] == b'\\' {
                    i += 1;
                    if i < b.len() {
                        i += src[i..].chars().next().map_or(1, char::len_utf8);
                    }
                    continue;
                }
                if triple {
                    if i + 2 < b.len() && b[i] == q && b[i + 1] == q && b[i + 2] == q {
                        i += 3;
                        break;
                    }
                } else if b[i] == q {
                    i += 1;
                    break;
                }
                if is_f {
                    if b[i] == b'{' {
                        if i + 1 < b.len() && b[i + 1] == b'{' {
                            i += 2;
                            continue;
                        }
                        brace += 1;
                        out.push(' ');
                        i += 1;
                        continue;
                    } else if b[i] == b'}' && brace > 0 {
                        brace -= 1;
                        out.push(' ');
                        i += 1;
                        continue;
                    } else if brace > 0 {
                        let ch = src[i..].chars().next().unwrap();
                        out.push(ch);
                        i += ch.len_utf8();
                        continue;
                    }
                }
                let ch = src[i..].chars().next().unwrap();
                if ch == '\n' {
                    out.push('\n');
                }
                i += ch.len_utf8();
            }
            out.push(' ');
            continue;
        }
        let ch = src[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn has_f_prefix(b: &[u8], quote_pos: usize) -> bool {
    let mut s = quote_pos;
    while s > 0 && b[s - 1].is_ascii_alphabetic() {
        s -= 1;
    }
    let pref = &b[s..quote_pos];
    if pref.is_empty() || pref.len() > 2 || (s > 0 && (b[s - 1].is_ascii_alphanumeric() || b[s - 1] == b'_')) {
        return false;
    }
    pref.iter().all(|c| matches!(c.to_ascii_lowercase(), b'f' | b'r' | b'b' | b'u'))
        && pref.iter().any(|c| c.eq_ignore_ascii_case(&b'f'))
}

fn ident_used_in_py(clean_body: &str, ident: &str) -> bool {
    let b = clean_body.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let dotted = s > 0 && b[s - 1] == b'.';
            if !dotted && &clean_body[s..i] == ident {
                return true;
            }
        } else {
            i += clean_body[i..].chars().next().map_or(1, char::len_utf8);
        }
    }
    false
}

#[allow(clippy::too_many_arguments)]
fn analyze_row_param(
    clean_body: &str,
    param: &str,
    module: Option<&PyModule>,
    file_path: Option<&Path>,
    base_dir: &Path,
    depth: usize,
    py_cache: &mut HashMap<PathBuf, (PyModule, String)>,
    visited: &mut BTreeSet<(String, String)>,
    usage: &mut RowUsage,
) {
    let b = clean_body.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let dotted = s > 0 && b[s - 1] == b'.';
            if !dotted && &clean_body[s..i] == param && i < b.len() && b[i] == b'.' {
                let fs = i + 1;
                let mut fe = fs;
                while fe < b.len() && (b[fe].is_ascii_alphanumeric() || b[fe] == b'_') {
                    fe += 1;
                }
                if fe > fs {
                    let mut after = fe;
                    while after < b.len() && b[after].is_ascii_whitespace() {
                        after += 1;
                    }
                    if after >= b.len() || b[after] != b'(' {
                        usage.accessed_fields.insert(clean_body[fs..fe].to_string());
                    }
                }
            }
        } else {
            i += clean_body[i..].chars().next().map_or(1, char::len_utf8);
        }
    }

    let mut j = 0;
    while j < b.len() {
        if b[j].is_ascii_alphabetic() || b[j] == b'_' {
            let s = j;
            while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_' || b[j] == b'.') {
                j += 1;
            }
            let callee = clean_body[s..j].trim_end_matches('.');
            let mut k = j;
            while k < b.len() && matches!(b[k], b' ' | b'\t') {
                k += 1;
            }
            if k < b.len() && b[k] == b'(' && !preceded_by_def(clean_body, s) {
                let after_open = &clean_body[k + 1..];
                if let Some(close) = crate::dag::find_top(after_open, ')', 1) {
                    let inner = &after_open[..close];
                    for (arg_idx, raw_arg) in crate::dag::split_top(inner, ',').into_iter().enumerate() {
                        let arg = raw_arg.trim();
                        if arg.is_empty() {
                            continue;
                        }
                        let (kw, val) = split_py_kwarg(arg);
                        if val != param {
                            continue;
                        }
                        match callee {
                            "asdict" | "dataclasses.asdict" => usage.uses_asdict = true,
                            "getattr" | "vars" | "dataclasses.fields" | "fields" => usage.uses_dynamic = true,
                            _ => {
                                let helper_name = callee.strip_prefix("self.").unwrap_or(callee);
                                if let Some(PySymbol::Func(helper)) =
                                    module.and_then(|m| m.symbols.get(helper_name))
                                {
                                    let hp = kw
                                        .and_then(|k| helper.params.iter().find(|p| p.name == k))
                                        .or_else(|| helper.params.get(arg_idx));
                                    if let Some(hp) = hp {
                                        let hpn = hp.name.trim_start_matches('*');
                                        if visited.insert((helper.name.clone(), hpn.to_string())) {
                                            let hbody =
                                                strip_py_comments_and_strings(&py_func_body(&helper.source));
                                            analyze_row_param(
                                                &hbody, hpn, module, file_path, base_dir, depth, py_cache, visited,
                                                usage,
                                            );
                                        }
                                    }
                                } else if depth < 3
                                    && let Some(cur_path) = file_path
                                    && let Some((ext_path, ext_mod, helper)) =
                                        resolve_external_py_helper(cur_path, base_dir, callee, py_cache)
                                {
                                    let hp = kw
                                        .and_then(|k| helper.params.iter().find(|p| p.name == k))
                                        .or_else(|| helper.params.get(arg_idx));
                                    if let Some(hp) = hp {
                                        let hpn = hp.name.trim_start_matches('*');
                                        let visit_key = format!("{}:{}", ext_path.display(), helper.name);
                                        if visited.insert((visit_key, hpn.to_string())) {
                                            let hbody =
                                                strip_py_comments_and_strings(&py_func_body(&helper.source));
                                            analyze_row_param(
                                                &hbody,
                                                hpn,
                                                Some(&ext_mod),
                                                Some(&ext_path),
                                                base_dir,
                                                depth + 1,
                                                py_cache,
                                                visited,
                                                usage,
                                            );
                                        }
                                    }
                                } else {
                                    usage.escaped = true;
                                }
                            }
                        }
                    }
                }
            }
        } else {
            j += clean_body[j..].chars().next().map_or(1, char::len_utf8);
        }
    }
}

fn resolve_external_py_helper(
    cur_path: &Path,
    base_dir: &Path,
    callee: &str,
    py_cache: &mut HashMap<PathBuf, (PyModule, String)>,
) -> Option<(PathBuf, PyModule, crate::pyast::PyFunc)> {
    let raw = if let Some((_, src)) = py_cache.get(cur_path) {
        src.clone()
    } else {
        let s = std::fs::read_to_string(cur_path).ok()?;
        let m = inspect_file(cur_path).ok()?;
        py_cache.insert(cur_path.to_path_buf(), (m, s.clone()));
        s
    };
    let resolve_mod = |level: usize, module: &str| -> Option<PathBuf> {
        let in_dir = |dir: &Path| {
            let p = module.split('.').filter(|s| !s.is_empty()).fold(dir.to_path_buf(), |a, s| a.join(s));
            if !module.is_empty() && p.with_extension("py").is_file() {
                Some(p.with_extension("py"))
            } else {
                p.join("__init__.py").is_file().then(|| p.join("__init__.py"))
            }
        };
        if level > 0 {
            (1..level).try_fold(cur_path.parent()?, |d, _| d.parent()).and_then(in_dir)
        } else {
            [cur_path.parent(), Some(base_dir)].into_iter().flatten().find_map(in_dir)
        }
    };
    let (target_path, orig_name) = find_py_import_target(&raw, callee, &resolve_mod)?;
    if !py_cache.contains_key(&target_path) {
        let s = std::fs::read_to_string(&target_path).ok()?;
        let m = inspect_file(&target_path).ok()?;
        py_cache.insert(target_path.clone(), (m, s));
    }
    let (ext_mod, _) = py_cache.get(&target_path)?;
    let PySymbol::Func(helper) = ext_mod.symbols.get(&orig_name)? else { return None };
    Some((target_path, ext_mod.clone(), helper.clone()))
}

fn find_py_import_target(
    raw: &str,
    callee: &str,
    resolve_mod: &impl Fn(usize, &str) -> Option<PathBuf>,
) -> Option<(PathBuf, String)> {
    let (mod_prefix, attr) = callee.rsplit_once('.').map_or((None, callee), |(m, a)| (Some(m), a));
    for line in raw.lines() {
        let clean = crate::dag::strip_py_line(line, false);
        let t = clean.trim();
        if let Some((lhs, rhs)) = t.strip_prefix("from ").and_then(|r| r.split_once(" import ")) {
            let lhs = lhs.trim();
            let level = lhs.bytes().take_while(|&b| b == b'.').count();
            let module = lhs[level..].trim();
            let inner = rhs.trim().trim_start_matches('(').trim_end_matches(')');
            for part in inner.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (orig, alias) = part.split_once(" as ").map_or((part, part), |(o, a)| (o.trim(), a.trim()));
                if mod_prefix.is_none() && alias == callee {
                    let path = resolve_mod(level, module)?;
                    return Some((path, orig.to_string()));
                }
                if mod_prefix == Some(alias) {
                    let sub = if module.is_empty() { orig.to_string() } else { format!("{module}.{orig}") };
                    if let Some(path) = resolve_mod(level, &sub) {
                        return Some((path, attr.to_string()));
                    }
                }
            }
        } else if let Some(rest) = t.strip_prefix("import ")
            && let Some(pfx) = mod_prefix
        {
            for part in rest.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (m, a) = part.split_once(" as ").map_or((part, part), |(m, a)| (m.trim(), a.trim()));
                if a == pfx {
                    let path = resolve_mod(0, m)?;
                    return Some((path, attr.to_string()));
                }
            }
        }
    }
    None
}

fn is_imported_module(entry: &std::path::Path) -> bool {
    if entry.extension().and_then(|e| e.to_str()) != Some("tlane") {
        return false;
    }
    let Some(file_name) = entry.file_name().and_then(|n| n.to_str()) else { return false };
    let Some(dir) = entry.parent() else { return false };
    let mut dirs = vec![dir.to_path_buf()];
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            if e.path().is_dir() {
                dirs.push(e.path());
            }
        }
    }
    for d in dirs {
        let Ok(rd) = std::fs::read_dir(d) else { continue };
        for e in rd.flatten() {
            let p = e.path();
            if p == entry {
                continue;
            }
            if !matches!(p.extension().and_then(|x| x.to_str()), Some("tlane" | "trun")) {
                continue;
            }
            if let Ok(src) = std::fs::read_to_string(&p)
                && src.lines().any(|l| l.trim_start().starts_with("import ") && l.contains(file_name))
            {
                return true;
            }
        }
    }
    false
}

fn check_unused_tlane_bindings(resolved: &Resolved, warnings: &mut Vec<Diag>) {
    let mut used = resolved.fn_referenced.clone();
    collect_used_idents(&resolved.items, &mut used);
    let has_entry = !resolved.entry.as_os_str().is_empty();
    let exported_module = has_entry && is_imported_module(&resolved.entry);
    let imported: BTreeSet<&str> = if has_entry {
        resolved
            .origins
            .iter()
            .filter(|(_, o)| o.file != resolved.entry)
            .map(|(k, _)| k.as_str())
            .collect()
    } else {
        BTreeSet::new()
    };
    for item in &resolved.items {
        match item {
            Item::PyImport { items: syms, .. } => {
                for sym in syms {
                    let name = sym.local_name();
                    if !name.starts_with('_') && !used.contains(name) {
                        warnings.push(Diag {
                            span: sym.span,
                            message: format!("unused python import '{name}'"),
                        });
                    }
                }
            }
            Item::Let { pat, tier: crate::ast::Tier::Ephemeral, .. } if !exported_module => {
                for name in pat.bound_names() {
                    if !name.starts_with('_') && !used.contains(name) && !imported.contains(name) {
                        warnings.push(Diag {
                            span: pat.span(),
                            message: format!("unused ephemeral binding '{name}' — prefix with '_' if intentional"),
                        });
                    }
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn collect_used_idents(items: &[Item], out: &mut BTreeSet<String>) {
    for item in items {
        match item {
            Item::Let { pat, value, .. } => {
                collect_pat_types(pat, out);
                collect_expr_idents(value, out);
            }
            Item::OpDecl { value, .. } | Item::ActorDecl { value, .. } => collect_expr_idents(value, out),
            Item::Fn { body, ret, .. } => {
                collect_used_idents(body, out);
                if let Some(r) = ret { collect_expr_idents(r, out); }
            }
            Item::Tune { targets, args, .. } => {
                targets.iter().for_each(|e| collect_expr_idents(e, out));
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Storage { target, args, .. } => {
                collect_expr_idents(target, out);
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Run { args, .. } | Item::Project { args, .. } | Item::Worker { args, .. } => {
                args.iter().for_each(|a| collect_expr_idents(&a.value, out));
            }
            Item::Type(td) => match &td.body {
                crate::ast::TypeBody::Record(fs) => fs.iter().for_each(|f| collect_type_idents(&f.ty, out)),
                crate::ast::TypeBody::Union(vs) => vs.iter().for_each(|v| { out.insert(v.clone()); }),
            },
            _ => {}
        }
    }
}

fn collect_pat_types(pat: &Pattern, out: &mut BTreeSet<String>) {
    match pat {
        Pattern::Typed { ty, .. } => collect_type_idents(ty, out),
        Pattern::Tuple(ps, _) => ps.iter().for_each(|p| collect_pat_types(p, out)),
        Pattern::Ident(..) => {}
    }
}

fn collect_type_idents(ty: &crate::ast::TypeExpr, out: &mut BTreeSet<String>) {
    match ty {
        crate::ast::TypeExpr::Named(n) => {
            out.insert(n.clone());
            if let Some((_, tail)) = n.rsplit_once('.') {
                out.insert(tail.to_string());
            }
        }
        crate::ast::TypeExpr::List(i) | crate::ast::TypeExpr::Optional(i) => collect_type_idents(i, out),
        crate::ast::TypeExpr::Dict(k, v) => {
            collect_type_idents(k, out);
            collect_type_idents(v, out);
        }
    }
}

pub(crate) fn collect_expr_idents(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Ident(n, _) => { out.insert(n.clone()); }
        Expr::Field { base, .. } | Expr::VersionAt { base, .. } => collect_expr_idents(base, out),
        Expr::Index { base, index, .. } => {
            collect_expr_idents(base, out);
            collect_expr_idents(index, out);
        }
        Expr::Call { callee, args, .. } | Expr::Actor { callee, args, .. } => {
            collect_expr_idents(callee, out);
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Expr::Stream { target, args, .. } => {
            collect_expr_idents(target, out);
            args.iter().for_each(|a| collect_expr_idents(&a.value, out));
        }
        Expr::Loop { body, ret, .. } => {
            collect_used_idents(body, out);
            if let Some(r) = ret { collect_expr_idents(r, out); }
        }
        Expr::Sql { params, parts, .. } => {
            params.iter().for_each(|a| collect_expr_idents(&a.value, out));
            for p in parts {
                if let crate::ast::SqlPart::Interp(e) = p { collect_expr_idents(e, out); }
            }
        }
        Expr::TableBlock(tb, _) => {
            if let Some(bt) = &tb.base_type { out.insert(bt.clone()); }
            for s in &tb.sources {
                if let Some(k) = &s.key { collect_expr_idents(k, out); }
                collect_expr_idents(&s.expr, out);
            }
            tb.fields.iter().for_each(|f| collect_type_idents(&f.ty, out));
            for c in &tb.columns {
                collect_pat_types(&c.pat, out);
                collect_expr_idents(&c.value, out);
            }
            tb.inline_rows.iter().for_each(|r| collect_expr_idents(r, out));
        }
        Expr::Spread(inner, _) => collect_expr_idents(inner, out),
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| collect_expr_idents(x, out)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| collect_expr_idents(v, out)),
        Expr::BinOp { lhs, rhs, .. } => {
            collect_expr_idents(lhs, out);
            collect_expr_idents(rhs, out);
        }
        Expr::Lit(..) => {}
    }
}

fn preceded_by_def(src: &str, pos: usize) -> bool {
    let prev = src[..pos].trim_end();
    prev.ends_with("def")
        && prev
            .len()
            .checked_sub(4)
            .is_none_or(|idx| !prev.as_bytes()[idx].is_ascii_alphanumeric() && prev.as_bytes()[idx] != b'_')
}

fn split_py_kwarg(arg: &str) -> (Option<&str>, &str) {
    if let Some(eq) = crate::dag::find_top(arg, '=', 0) {
        let b = arg.as_bytes();
        let prev = eq.checked_sub(1).map(|i| b[i]);
        let next = b.get(eq + 1).copied();
        if !matches!(prev, Some(b'=' | b'!' | b'<' | b'>' | b':')) && next != Some(b'=') {
            let k = arg[..eq].trim();
            if crate::dag::is_ident(k) {
                return (Some(k), arg[eq + 1..].trim());
            }
        }
    }
    (None, arg.trim())
}

fn collect_op_and_helper_sources<'a>(op: &'a OpInfo, module: Option<&'a PyModule>) -> Vec<&'a str> {
    let root_src = match &op.symbol {
        PySymbol::Func(f) => f.source.as_str(),
        PySymbol::Class(c) => c.source.as_str(),
    };
    let mut out = vec![root_src];
    let Some(m) = module else { return out };
    let mut seen: BTreeSet<&str> = BTreeSet::from([op.py_name.as_str()]);
    let mut queue: std::collections::VecDeque<&str> = std::collections::VecDeque::from([root_src]);
    while let Some(src) = queue.pop_front() {
        for id in src.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').filter(|s| crate::dag::is_ident(s)) {
            if !seen.insert(id) {
                continue;
            }
            let next = match m.symbols.get(id) {
                Some(PySymbol::Func(f)) => Some(f.source.as_str()),
                Some(PySymbol::Class(c)) => Some(c.source.as_str()),
                None => m.globals.get(id).map(String::as_str),
            };
            if let Some(s) = next {
                out.push(s);
                queue.push_back(s);
            }
        }
    }
    out
}

fn has_cache_decorator(clean: &str) -> bool {
    const PATS: &[&str] = &["@cache", "@functools.cache", "@lru_cache", "@functools.lru_cache"];
    PATS.iter().any(|pat| {
        clean.match_indices(pat).any(|(idx, _)| {
            clean[idx + pat.len()..]
                .as_bytes()
                .first()
                .is_none_or(|&b| !b.is_ascii_alphanumeric() && b != b'_')
        })
    })
}

fn has_sys_path_mutation(clean: &str) -> bool {
    clean.contains("sys.path.insert") || clean.contains("sys.path.append") || clean.contains("sys.modules[")
}

fn has_status_and_error(fields: &[PyField]) -> bool {
    fields.iter().any(|f| f.name == "status") && fields.iter().any(|f| f.name == "error")
}

fn tier_str(t: crate::ast::Tier) -> &'static str {
    match t {
        crate::ast::Tier::Stored => "$=",
        crate::ast::Tier::DiskCached => "$~=",
        crate::ast::Tier::Cached => "~=",
        crate::ast::Tier::Ephemeral => "=",
    }
}

fn unwrap_batch_ret(ret: &str) -> &str {
    let t = ret.trim().trim_matches('"').trim_matches('\'');
    t.strip_prefix("list[").and_then(|s| s.strip_suffix(']')).map(str::trim).unwrap_or(t)
}

fn is_stream_ann(ann: &str) -> bool {
    matches!(ann.trim().split('[').next().unwrap_or(""), "Iterator" | "Iterable" | "Generator")
}

fn infer_lit_ty(e: &Expr) -> &'static str {
    match e {
        Expr::Lit(Lit::Str(_), _) => "str",
        Expr::Lit(Lit::Int(_), _) => "int",
        Expr::Lit(Lit::Float(_), _) => "float",
        Expr::Lit(Lit::Bool(_), _) => "bool",
        _ => "any",
    }
}
