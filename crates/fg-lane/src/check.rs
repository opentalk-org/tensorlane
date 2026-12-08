//! Static type, shape, column, and deploy-target checker for resolved `.lane` projects.
use crate::ast::{
    Arg, ColDef, Expr, FromSource, Item, Lit, Pattern, Span, SqlPart, TableBlock, Tier, TypeBody, TypeExpr,
};
use crate::deploy::check_refs_and_deploy;
use crate::plan::{callee_name, fmt_type, is_untyped_dict};
use crate::pyast::{PyField, PyModule, PySymbol, inspect_file, op_key, resolve_py_source};
use crate::resolve::Resolved;
use crate::tvar::check_ext_items;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};

type FieldReads = BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>>;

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
    root_of: BTreeMap<String, String>,
    called_ops: Vec<(OpInfo, Vec<Arg>, Span)>,
    diags: Vec<Diag>,
}
impl Checker {
    fn err(&mut self, span: Span, msg: impl Into<String>) {
        self.diags.push(Diag { span, message: msg.into() });
    }
    fn warn(&mut self, span: Span, msg: impl Into<String>) {
        self.report.warnings.push(Diag { span, message: msg.into() });
    }
    fn resolve_root<'a>(&'a self, mut name: &'a str) -> &'a str {
        let mut seen = BTreeSet::new();
        while let Some(parent) = self.root_of.get(name) {
            if !seen.insert(name) {
                break;
            }
            name = parent.as_str();
        }
        name
    }
    fn sql_single_root(&self, parts: &[SqlPart]) -> Option<String> {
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
            let sibs = path
                .parent()
                .into_iter()
                .flat_map(|d| [Some(d), d.parent()])
                .flatten()
                .map(|d| d.join("types.py"))
                .filter(|p| p.is_file() && *p != path);
            for sib in sibs {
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
                if let PySymbol::Class(cls) = py_sym {
                    if let Some(h) = extract_fg_schema_hash(&cls.source) {
                        self.py_schema_hashes.insert(sym.name.clone(), (h, sym.span));
                    }
                    if py_sym.is_record() {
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
                            for f in cls.fields.iter().filter(|f| is_untyped_dict(&f.annotation)) {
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
                }
                if !py_sym.is_record() {
                    if let Some(ty) = py_sym.return_type() {
                        if self.strict && is_untyped_dict(ty) {
                            self.err(
                                sym.span,
                                format!(
                                    "op '{local}' returns untyped dict/Any; use TypedDict/dataclass or json"
                                ),
                            );
                        } else {
                            for undecl in crate::types::undeclared_py_types(ty, &self.tlane_types) {
                                self.err(
                                    sym.span,
                                    format!("op '{local}' returns undeclared custom type '{undecl}' — declare 'type {undecl} {{ ... }}' in .tlane and run 'fg codegen'"),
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
                let (op_key, reached) = crate::pyast::op_key_for_path(&path, &sym.name)
                    .unwrap_or_else(|| (op_key(module, &sym.name).unwrap_or_default(), Vec::new()));
                self.report.ops.insert(
                    local.clone(),
                    OpInfo {
                        local_name: local,
                        py_name: sym.name.clone(),
                        source: source.clone(),
                        resolved_path: path.clone(),
                        op_key,
                        reached,
                        symbol: py_sym.clone(),
                    },
                );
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
    fn add_table_src(
        &self,
        name: &str,
        span: Span,
        s: &mut TableSchema,
        src_roots: &mut BTreeSet<String>,
        src_schemas: &mut Vec<(String, Span, BTreeMap<String, String>)>,
    ) {
        src_roots.insert(self.resolve_root(name).to_string());
        if let Some(up) = self.report.tables.get(name)
            && !up.is_open
        {
            src_schemas.push((name.to_string(), span, up.columns.clone()));
        }
        s.writers.push(name.into());
        match self.report.tables.get(name) {
            Some(up) => {
                s.columns.extend(up.columns.clone());
                s.is_open |= up.is_open;
            }
            None => s.is_open = true,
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
        let (mut src_schemas, mut src_roots) = (Vec::new(), BTreeSet::new());
        for src in &tb.sources {
            match &src.expr {
                Expr::List(..) => _ = s.columns.insert("value".into(), "any".into()),
                Expr::Ident(n, _) => {
                    self.add_table_src(n, src.span, &mut s, &mut src_roots, &mut src_schemas)
                }
                Expr::VersionAt { base, .. } => match base.as_ref() {
                    Expr::Ident(n, _) => {
                        self.add_table_src(n, src.span, &mut s, &mut src_roots, &mut src_schemas)
                    }
                    _ => s.is_open = true,
                },
                Expr::Index { base, index, span } => {
                    if let Expr::Ident(b, _) = base.as_ref() {
                        (src_roots.insert(self.resolve_root(b).to_string()), s.writers.push(b.clone()));
                    }
                    match index.as_ref() {
                        Expr::Ident(ty, _) if self.report.records.contains_key(ty) => {
                            let cols: BTreeMap<_, _> = self.report.records[ty]
                                .iter()
                                .map(|f| (f.name.clone(), f.annotation.clone()))
                                .collect();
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
                        self.err(
                            *span,
                            format!(
                                "`from {}(...)` expects a generator op (`yield` or `list[...]`)",
                                op.local_name
                            ),
                        );
                    }
                    self.check_stream_args(&op, args, None, *span);
                    match op.symbol.return_type().and_then(|r| self.record_fields(r)) {
                        Some(fs) => {
                            let cols: BTreeMap<_, _> =
                                fs.into_iter().map(|f| (f.name, f.annotation)).collect();
                            src_schemas.push((op.local_name.clone(), src.span, cols.clone()));
                            s.columns.extend(cols);
                        }
                        None => s.is_open = true,
                    }
                }
                Expr::Sql { params, parts, .. } => {
                    if let Some(r) = self.sql_single_root(parts) {
                        src_roots.insert(r);
                    }
                    let recs = self.all_records();
                    match crate::sql_types::infer_sql_schema(
                        params,
                        parts,
                        &self.report.tables,
                        &recs,
                        &self.vars,
                    ) {
                        Ok(cols) => {
                            src_schemas.push(("sql".into(), src.span, cols.clone()));
                            s.columns.extend(cols);
                            self.propagate_sql_col_ops(params, parts, &recs, &mut s);
                        }
                        Err(_) => s.is_open = true,
                    }
                }
                Expr::Field { .. } => {
                    let hit = crate::plan::expr_path(&src.expr).and_then(|p| {
                        let leaf = p.rsplit('.').next().unwrap_or(&p).to_string();
                        if self.report.tables.contains_key(&p) {
                            Some(p)
                        } else {
                            self.report.tables.contains_key(&leaf).then_some(leaf)
                        }
                    });
                    match hit {
                        Some(n) => self.add_table_src(&n, src.span, &mut s, &mut src_roots, &mut src_schemas),
                        None => s.is_open = true,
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
        if tb.sources.len() == 1
            && src_roots.len() == 1
            && let Some(root) = src_roots.into_iter().next()
            && root != table
        {
            self.root_of.insert(table.to_string(), root);
        }
        tb.columns.iter().for_each(|c| self.check_col(table, c, &mut s));
        s
    }

    fn check_multi_writer_alignment(
        &mut self,
        table: &str,
        tb: &TableBlock,
        src_schemas: &[(String, Span, BTreeMap<String, String>)],
    ) {
        let is_sys = |c: &str| c.starts_with('_') || c == "id";
        if !tb.fields.is_empty() {
            let expected: Vec<_> = tb
                .fields
                .iter()
                .filter(|f| !is_sys(&f.name))
                .map(|f| PyField { name: f.name.clone(), annotation: fmt_type(&f.ty) })
                .collect();
            for (src_name, src_span, cols) in src_schemas {
                let actual: Vec<_> = cols
                    .iter()
                    .filter(|(k, _)| !is_sys(k))
                    .map(|(k, v)| PyField { name: k.clone(), annotation: v.clone() })
                    .collect();
                if let Err(errs) = crate::types::check_structural_compat(&actual, &expected) {
                    errs.into_iter().for_each(|e| {
                        self.err(*src_span, format!("multi-writer table '{table}': source '{src_name}': {e}"))
                    });
                }
            }
            return;
        }
        let Some((ref_name, _, ref_cols)) = (src_schemas.len() >= 2).then(|| &src_schemas[0]) else { return };
        let ref_set: BTreeSet<&str> = ref_cols.keys().map(String::as_str).filter(|c| !is_sys(c)).collect();
        for (src_name, src_span, cols) in &src_schemas[1..] {
            let cur_set: BTreeSet<&str> = cols.keys().map(String::as_str).filter(|c| !is_sys(c)).collect();
            let missing: Vec<_> = ref_set.difference(&cur_set).copied().collect();
            let extra: Vec<_> = cur_set.difference(&ref_set).copied().collect();
            if !missing.is_empty() || !extra.is_empty() {
                let parts: Vec<_> = [
                    (!missing.is_empty()).then(|| format!("missing: {}", missing.join(", "))),
                    (!extra.is_empty()).then(|| format!("extra: {}", extra.join(", "))),
                ]
                .into_iter()
                .flatten()
                .collect();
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
                if !crate::types::types_compatible(cur_ty, ref_ty)
                    && !crate::types::types_compatible(ref_ty, cur_ty)
                {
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
                        self.err(
                            *span,
                            format!("1->1 column on '{table}' cannot call generator '{}'", o.local_name),
                        );
                    }
                    self.check_stream_args(o, args, Some((table, s)), *span);
                }
                op
            }
            _ => None,
        };
        match &col.pat {
            Pattern::Ident(n, _) => {
                let ty = unwrap_batch_ret(op.as_ref().and_then(|o| o.symbol.return_type()).unwrap_or("any"));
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
            let elems: Vec<_> = inner.split(',').map(str::trim).collect();
            if !elems.contains(&"...") && elems.len() != names.len() {
                self.err(
                    span,
                    format!("tuple '{ret}' has {} elements, unpack binds {}", elems.len(), names.len()),
                );
            }
        }
    }
    fn check_stream_args(
        &mut self,
        op: &OpInfo,
        args: &[Arg],
        cur: Option<(&str, &TableSchema)>,
        call_span: Span,
    ) {
        self.called_ops.push((op.clone(), args.to_vec(), call_span));
        self.check_no_op_args(args, &op.local_name, false);
        let params = op.symbol.params();
        let mut roots = Vec::new();
        for (i, a) in args.iter().enumerate() {
            let p =
                a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw));
            if p.and_then(|p| p.annotation.as_deref()).is_some_and(is_stream_ann)
                && !matches!(a.value, Expr::Stream { .. })
            {
                self.err(
                    a.span,
                    format!("parameter '{}' of '{}' requires `stream(...)`", p.unwrap().name, op.local_name),
                );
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
            } else if matches!(a.value, Expr::Field { .. })
                && let Some(tbl) = crate::dag::root_ident(&a.value)
                && (cur.is_some_and(|(n, _)| n == tbl) || self.report.tables.contains_key(tbl))
            {
                roots.push(self.resolve_root(tbl).to_string());
            }
        }
        if !roots.is_empty() && !args.iter().any(|a| matches!(a.value, Expr::Stream { .. })) {
            let keys: Vec<_> =
                roots.iter().map(|r| Key::derive(fg_model::ids::Domain::Group, &[r.as_bytes()])).collect();
            if let Err(msg) = fg_logic::value_edge::check_single_root(&keys) {
                self.err(call_span, format!("op '{}': {msg}", op.local_name));
            }
        }
        crate::types::check_call_structural(&self.report, &self.mod_records, cur, op, args, &mut self.diags);
    }
    fn check_no_op_args(&mut self, args: &[Arg], target: &str, in_init: bool) {
        args.iter().for_each(|a| self.check_expr_no_op(&a.value, target, in_init));
    }
    fn check_expr_no_op(&mut self, e: &Expr, target: &str, in_init: bool) {
        match e {
            Expr::Ident(id, sp)
                if self.report.ops.contains_key(id)
                    && !self.report.tables.contains_key(id)
                    && !self.report.views.contains(id)
                    && !self.report.values.contains(id) =>
            {
                self.err(
                    *sp,
                    format!(
                        "cannot pass Python op '{id}' as an argument to '{target}'; \
                     expose a plain Python function per implementation and import it directly \
                     (do not use a factory or string dispatcher)"
                    ),
                );
            }
            Expr::Stream { span, .. } if in_init => {
                self.err(*span, format!("cannot pass `stream(...)` inside op init arguments of '{target}'"));
            }
            Expr::Call { callee, args, span } => match callee_name(callee) {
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
                other => self.err(
                    *span,
                    format!(
                        "call '{}(...)' inside arguments of '{target}' cannot be lowered (unknown op)",
                        other.unwrap_or("<expr>")
                    ),
                ),
            },
            Expr::List(xs, _) | Expr::Tuple(xs, _) => {
                xs.iter().for_each(|x| self.check_expr_no_op(x, target, in_init))
            }
            Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| self.check_expr_no_op(v, target, in_init)),
            _ => {}
        }
    }
    fn propagate_sql_col_ops(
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
        for cg in manifest.codegen.iter().filter(|c| !c.out.is_empty()) {
            let out_file =
                if Path::new(&cg.out).is_absolute() { PathBuf::from(&cg.out) } else { root.join(&cg.out) };
            if out_file.is_file()
                && let Ok(m) = inspect_file(&out_file)
            {
                collect_module_schema_hashes(&m, Span::default(), false, &mut self.py_schema_hashes);
            }
        }
        for item in items {
            if let Item::Type(td) = item
                && let TypeBody::Record(fields) = &td.body
                && let Some((actual, span)) = self.py_schema_hashes.get(&td.name).cloned()
                && actual != crate::codegen::schema_hash(fields)
            {
                self.err(
                    if span.line > 0 { span } else { td.span },
                    format!("stale generated type '{}' — run 'fg codegen' to refresh", td.name),
                );
            }
        }
    }
    fn check_op_hygiene_warnings(&mut self, items: &[Item]) {
        let (mut warned_cache, mut warned_sys_path) = (BTreeSet::new(), BTreeSet::new());
        let mut warns = Vec::new();
        for (op, _args, call_span) in &self.called_ops {
            let (mut uses_cache, mut mutates_sys) = (false, false);
            for src in collect_op_and_helper_sources(op, self.py_modules.get(&op.source)) {
                let clean = strip_py_comments_and_strings(src);
                uses_cache |= has_cache_decorator(&clean);
                mutates_sys |= has_sys_path_mutation(&clean);
                if uses_cache && mutates_sys {
                    break;
                }
            }
            if uses_cache && warned_cache.insert(op.local_name.clone()) {
                warns.push((
                    *call_span,
                    format!(
                        "op '{}' uses @cache/@lru_cache — use a stateful op class (__init__ + __call__) so Fieldgraph manages lifecycle and VRAM",
                        op.local_name
                    ),
                ));
            }
            if mutates_sys && warned_sys_path.insert(op.local_name.clone()) {
                warns.push((
                    *call_span,
                    format!(
                        "op '{}' mutates sys.path/sys.modules at runtime — declare dependencies in the file's PEP 723 '# /// script' header instead",
                        op.local_name
                    ),
                ));
            }
        }
        let mut warned_records = BTreeSet::new();
        for item in items {
            let Item::PyImport { source, items: syms, span } = item else { continue };
            let Some(module) = self.py_modules.get(source) else { continue };
            let all_syms = syms
                .iter()
                .filter_map(|s| Some((module.symbols.get(&s.name)?, s.span)))
                .chain(module.symbols.values().map(|s| (s, *span)));
            for (py_sym, sp) in all_syms {
                if let PySymbol::Class(cls) = py_sym
                    && py_sym.is_record()
                    && has_status_and_error(&cls.fields)
                    && warned_records.insert(cls.name.clone())
                {
                    warns.push((
                        sp,
                        format!(
                            "record '{}' embeds status/error fields — filter invalid rows in SQL and let real errors raise into fg.errors",
                            cls.name
                        ),
                    ));
                }
            }
        }
        warns.into_iter().for_each(|(sp, msg)| self.warn(sp, msg));
    }
    fn check_unused_data_lint(&mut self, resolved: &Resolved) {
        let mut warned_unused = BTreeSet::new();
        for (op, _args, call_span) in std::mem::take(&mut self.called_ops) {
            let Some(func) = op.symbol.as_callable() else { continue };
            let clean_body = strip_py_comments_and_strings(&py_func_body(&func.source));
            let false = clean_body.trim() == "..." else { continue };
            for pname in func.params.iter().map(|p| p.name.trim_start_matches('*')) {
                if !pname.is_empty()
                    && !matches!(pname, "self" | "cls")
                    && !pname.starts_with('_')
                    && !ident_used_in_py(&clean_body, pname)
                    && warned_unused.insert((op.local_name.clone(), pname.to_string()))
                {
                    self.warn(
                        call_span,
                        format!(
                            "unused parameter '{pname}' in op '{}' — prefix with '_' if intentional",
                            op.local_name
                        ),
                    );
                }
            }
        }
        check_unused_tlane_bindings(resolved, &mut self.report.warnings);
    }
    fn check_disjoint_struct_readers(&mut self, items: &[Item]) {
        let (mut reads, mut col_spans) = (FieldReads::new(), BTreeMap::new());
        collect_struct_field_reads(items, &self.report.tables, &mut reads, &mut col_spans);
        for ((tbl, col), consumers) in reads {
            let Some(ty_raw) = self.report.tables.get(&tbl).and_then(|t| t.columns.get(&col)) else {
                continue;
            };
            let ty_name = ty_raw.trim().trim_end_matches('?').trim_end_matches("| None").trim();
            let Some(fields) = self.report.records.get(ty_name).filter(|fs| fs.len() >= 2) else { continue };
            let valid: BTreeSet<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            let filtered: Vec<_> = consumers
                .iter()
                .map(|(c, fs)| {
                    (c, fs.iter().map(String::as_str).filter(|f| valid.contains(f)).collect::<BTreeSet<_>>())
                })
                .filter(|(_, fs)| !fs.is_empty() && fs.len() < valid.len())
                .collect();
            'pair: for i in 0..filtered.len() {
                for j in (i + 1)..filtered.len() {
                    if filtered[i].1.is_disjoint(&filtered[j].1) {
                        let join = |s: &BTreeSet<&str>| s.iter().copied().collect::<Vec<_>>().join(", ");
                        let span = col_spans.get(&(tbl.clone(), col.clone())).copied().unwrap_or_default();
                        let message = format!(
                            "column '{tbl}.{col}' (type '{ty_name}') has disjoint field readers ('{}' reads {{{}}} vs '{}' reads {{{}}}) — split into sibling table columns so each consumer only hashes and reads what it needs",
                            filtered[i].0,
                            join(&filtered[i].1),
                            filtered[j].0,
                            join(&filtered[j].1),
                        );
                        self.report.warnings.push(Diag { span, message });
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
    reads: &mut FieldReads,
    col_spans: &mut BTreeMap<(String, String), Span>,
) {
    for item in items {
        let Item::Let { pat, value, .. } = item else { continue };
        let owner = pat.bound_names().first().copied().unwrap_or("_");
        match value {
            Expr::TableBlock(tb, _) => {
                let single_from = match tb.sources.as_slice() {
                    [FromSource { expr: Expr::Ident(t, _), .. }] => Some(t.as_str()),
                    _ => None,
                };
                tb.fields
                    .iter()
                    .for_each(|f| _ = col_spans.entry((owner.into(), f.name.clone())).or_insert(f.span));
                for c in &tb.columns {
                    let cname = c.pat.bound_names().first().copied().unwrap_or("_");
                    col_spans.entry((owner.into(), cname.into())).or_insert(c.span);
                    collect_expr_field_reads(
                        &c.value,
                        single_from,
                        owner,
                        tables,
                        &format!("{owner}.{cname}"),
                        reads,
                    );
                }
            }
            Expr::Sql { parts, .. } => collect_sql_field_reads(parts, owner, tables, reads),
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
    reads: &mut FieldReads,
) {
    match expr {
        Expr::Field { base: inner, field, .. } => {
            let target = match inner.as_ref() {
                Expr::Field { base, field: col, .. } => match base.as_ref() {
                    Expr::Ident(tbl, _) if tables.contains_key(tbl) => Some((tbl.clone(), col.clone())),
                    _ => None,
                },
                Expr::Ident(col, _) => {
                    let tbl = if tables.get(self_tbl).is_some_and(|t| t.columns.contains_key(col)) {
                        Some(self_tbl)
                    } else {
                        single_from.filter(|t| tables.get(*t).is_some_and(|s| s.columns.contains_key(col)))
                    };
                    tbl.map(|t| (t.to_string(), col.clone()))
                }
                _ => None,
            };
            if let Some(key) = target {
                reads.entry(key).or_default().entry(consumer.to_string()).or_default().insert(field.clone());
                return;
            }
            collect_expr_field_reads(inner, single_from, self_tbl, tables, consumer, reads);
        }
        Expr::Call { callee, args, .. } => {
            collect_expr_field_reads(callee, single_from, self_tbl, tables, consumer, reads);
            args.iter().for_each(|a| {
                collect_expr_field_reads(&a.value, single_from, self_tbl, tables, consumer, reads)
            });
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs
            .iter()
            .for_each(|x| collect_expr_field_reads(x, single_from, self_tbl, tables, consumer, reads)),
        Expr::Record(xs, _) => xs
            .iter()
            .for_each(|(_, v)| collect_expr_field_reads(v, single_from, self_tbl, tables, consumer, reads)),
        Expr::BinOp { lhs: a, rhs: b, .. } | Expr::Index { base: a, index: b, .. } => {
            collect_expr_field_reads(a, single_from, self_tbl, tables, consumer, reads);
            collect_expr_field_reads(b, single_from, self_tbl, tables, consumer, reads);
        }
        _ => {}
    }
}
const SQL_ALIAS_KWS: &str =
    "ON WHERE JOIN LEFT RIGHT INNER OUTER CROSS GROUP ORDER LIMIT HAVING UNION SELECT FROM";
fn collect_sql_field_reads(
    parts: &[SqlPart],
    consumer: &str,
    tables: &BTreeMap<String, TableSchema>,
    reads: &mut FieldReads,
) {
    let (mut aliases, mut full_sql) = (BTreeMap::new(), String::new());
    for (idx, part) in parts.iter().enumerate() {
        match part {
            SqlPart::Text(s) => full_sql.push_str(s),
            SqlPart::Interp(Expr::Ident(tbl, _)) if tables.contains_key(tbl) => {
                if let Some(SqlPart::Text(next)) = parts.get(idx + 1) {
                    let mut toks = next.split_whitespace();
                    let cand = toks
                        .next()
                        .and_then(|f| if f.eq_ignore_ascii_case("AS") { toks.next() } else { Some(f) });
                    if let Some(a) =
                        cand.map(|c| c.trim_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_'))
                        && !a.is_empty()
                        && !SQL_ALIAS_KWS.split(' ').any(|k| k.eq_ignore_ascii_case(a))
                    {
                        aliases.insert(a.to_string(), tbl.clone());
                    }
                }
                (aliases.entry(tbl.clone()).or_insert_with(|| tbl.clone()), full_sql.push_str(tbl));
            }
            SqlPart::Interp(_) => {}
        }
    }
    if aliases.is_empty() {
        return;
    }
    // Scan for `<alias>.<col>.<field>` tokens outside single-quoted SQL strings.
    let (bytes, mut i, mut in_sq) = (full_sql.as_bytes(), 0, false);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            (in_sq = !in_sq, i += 1);
        } else if !in_sq && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
            {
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
fn unquote(s: &str) -> Option<&str> {
    s.strip_prefix('"').and_then(|x| x.strip_suffix('"')).or_else(|| s.strip_prefix('\'')?.strip_suffix('\''))
}
fn collect_module_schema_hashes(
    module: &PyModule,
    span: Span,
    overwrite: bool,
    out: &mut BTreeMap<String, (String, Span)>,
) {
    let mut put = |k: String, h: String| {
        if overwrite { _ = out.insert(k, (h, span)) } else { _ = out.entry(k).or_insert((h, span)) }
    };
    for (name, sym) in &module.symbols {
        if let PySymbol::Class(cls) = sym
            && let Some(h) = extract_fg_schema_hash(&cls.source)
        {
            put(name.clone(), h);
        }
    }
    for (k, v) in &module.globals {
        if let Some(ty) = k.strip_prefix("_FG_SCHEMA_HASH_")
            && let Some(h) = v.split_once('=').and_then(|(_, r)| unquote(r.trim()))
        {
            put(ty.to_string(), h.to_string());
        }
    }
}
fn extract_fg_schema_hash(source: &str) -> Option<String> {
    source.lines().find_map(|line| {
        let stripped = crate::dag::strip_py_line(line, false);
        let rest = stripped.trim().strip_prefix("__fg_schema_hash__")?;
        rest.starts_with(|c: char| c.is_whitespace() || c == ':' || c == '=').then_some(())?;
        unquote(rest.split_once('=')?.1.trim()).map(str::to_string)
    })
}
fn py_func_body(source: &str) -> String {
    let (mut in_header, mut past_header, mut depth, mut out) = (false, false, 0i32, String::new());
    for line in source.lines() {
        if past_header {
            (out.push_str(line), out.push('\n'));
            continue;
        }
        if !in_header {
            let t = line.trim_start();
            let true = (t.starts_with("def ") || t.starts_with("async def ")) else { continue };
            in_header = true;
        }
        let (mut q, mut esc) = (0u8, false);
        for (idx, ch) in line.char_indices() {
            if q != 0 {
                (esc, q) = match (esc, ch) {
                    (true, _) => (false, q),
                    (false, '\\') => (true, q),
                    (false, c) if c.is_ascii() && c as u8 == q => (false, 0),
                    _ => (false, q),
                };
                continue;
            }
            match ch {
                '#' => break,
                '\'' | '"' => q = ch as u8,
                ':' if depth == 0 => {
                    (past_header = true, out.push_str(&line[idx + 1..]), out.push('\n'));
                    break;
                }
                _ => depth += crate::dag::brace_delta(ch),
            }
        }
    }
    out
}
fn strip_py_comments_and_strings(src: &str) -> String {
    let (b, mut out, mut i) = (src.as_bytes(), String::with_capacity(src.len()), 0);
    while i < b.len() {
        if b[i] == b'#' {
            i = b[i..].iter().position(|&c| c == b'\n').map_or(b.len(), |k| i + k);
            continue;
        }
        if b[i] == b'\'' || b[i] == b'"' {
            let (is_f, q) = (has_f_prefix(b, i), b[i]);
            let n = if b[i..].starts_with(&[q, q, q]) { 3 } else { 1 };
            (i += n, out.push(' '));
            let mut brace = 0usize;
            while i < b.len() {
                if b[i] == b'\\' {
                    i += 1;
                    if i < b.len() {
                        i += src[i..].chars().next().map_or(1, char::len_utf8);
                    }
                    continue;
                }
                if b[i..].starts_with(&[q; 3][..n]) {
                    i += n;
                    break;
                }
                if is_f && b[i] == b'{' {
                    if b.get(i + 1) == Some(&b'{') {
                        i += 2;
                    } else {
                        (brace += 1, out.push(' '), i += 1);
                    }
                    continue;
                }
                if is_f && b[i] == b'}' && brace > 0 {
                    (brace -= 1, out.push(' '), i += 1);
                    continue;
                }
                let ch = src[i..].chars().next().unwrap();
                if (is_f && brace > 0) || ch == '\n' {
                    out.push(ch);
                }
                i += ch.len_utf8();
            }
            out.push(' ');
            continue;
        }
        let ch = src[i..].chars().next().unwrap();
        (out.push(ch), i += ch.len_utf8());
    }
    out
}
fn has_f_prefix(b: &[u8], quote_pos: usize) -> bool {
    let s = (0..quote_pos).rev().take_while(|&i| b[i].is_ascii_alphabetic()).last().unwrap_or(quote_pos);
    let pref = &b[s..quote_pos];
    !pref.is_empty()
        && pref.len() <= 2
        && (s == 0 || (!b[s - 1].is_ascii_alphanumeric() && b[s - 1] != b'_'))
        && pref.iter().all(|c| matches!(c.to_ascii_lowercase(), b'f' | b'r' | b'b' | b'u'))
        && pref.iter().any(|c| c.eq_ignore_ascii_case(&b'f'))
}
fn ident_used_in_py(clean_body: &str, ident: &str) -> bool {
    let (b, mut i) = (clean_body.as_bytes(), 0);
    while i < b.len() {
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            if !(s > 0 && b[s - 1] == b'.') && &clean_body[s..i] == ident {
                return true;
            }
        } else {
            i += clean_body[i..].chars().next().map_or(1, char::len_utf8);
        }
    }
    false
}
fn is_imported_module(entry: &Path) -> bool {
    if entry.extension().and_then(|e| e.to_str()) != Some("tlane") {
        return false;
    }
    let (Some(file_name), Some(dir)) = (entry.file_name().and_then(|n| n.to_str()), entry.parent()) else {
        return false;
    };
    let mut dirs = vec![dir.to_path_buf()];
    if let Ok(rd) = std::fs::read_dir(dir) {
        dirs.extend(rd.flatten().map(|e| e.path()).filter(|p| p.is_dir()));
    }
    dirs.into_iter().filter_map(|d| std::fs::read_dir(d).ok()).flatten().flatten().any(|e| {
        let p = e.path();
        p != entry
            && matches!(p.extension().and_then(|x| x.to_str()), Some("tlane" | "trun"))
            && std::fs::read_to_string(&p).is_ok_and(|src| {
                src.lines().any(|l| l.trim_start().starts_with("import ") && l.contains(file_name))
            })
    })
}
fn check_unused_tlane_bindings(resolved: &Resolved, warnings: &mut Vec<Diag>) {
    let mut used = resolved.fn_referenced.clone();
    collect_used_idents(&resolved.items, &mut used);
    let has_entry = !resolved.entry.as_os_str().is_empty();
    let exported_module = has_entry && is_imported_module(&resolved.entry);
    let imported: BTreeSet<&str> = resolved
        .origins
        .iter()
        .filter(|(_, o)| has_entry && o.file != resolved.entry)
        .map(|(k, _)| k.as_str())
        .collect();
    for item in &resolved.items {
        match item {
            Item::PyImport { items: syms, .. } => warnings.extend(
                syms.iter()
                    .filter(|s| !s.local_name().starts_with('_') && !used.contains(s.local_name()))
                    .map(|s| Diag {
                        span: s.span,
                        message: format!("unused python import '{}'", s.local_name()),
                    }),
            ),
            Item::Let { pat, tier: Tier::Ephemeral, .. } if !exported_module => warnings.extend(
                pat.bound_names()
                    .into_iter()
                    .filter(|n| !n.starts_with('_') && !used.contains(*n) && !imported.contains(n))
                    .map(|n| Diag {
                        span: pat.span(),
                        message: format!("unused ephemeral binding '{n}' — prefix with '_' if intentional"),
                    }),
            ),
            _ => {}
        }
    }
}
pub(crate) fn collect_used_idents(items: &[Item], out: &mut BTreeSet<String>) {
    for item in items {
        match item {
            Item::Let { pat, value, .. } => (collect_pat_types(pat, out), collect_expr_idents(value, out)).0,
            Item::OpDecl { value, .. } | Item::ActorDecl { value, .. } => collect_expr_idents(value, out),
            Item::Fn { body, ret, .. } => {
                collect_used_idents(body, out);
                ret.iter().for_each(|r| collect_expr_idents(r, out));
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
                TypeBody::Record(fs) => fs.iter().for_each(|f| collect_type_idents(&f.ty, out)),
                TypeBody::Union(vs) => out.extend(vs.iter().cloned()),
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
fn collect_type_idents(ty: &TypeExpr, out: &mut BTreeSet<String>) {
    match ty {
        TypeExpr::Named(n) => {
            out.insert(n.clone());
            if let Some((_, tail)) = n.rsplit_once('.') {
                out.insert(tail.to_string());
            }
        }
        TypeExpr::List(i) | TypeExpr::Optional(i) => collect_type_idents(i, out),
        TypeExpr::Dict(k, v) => (collect_type_idents(k, out), collect_type_idents(v, out)).0,
    }
}
pub(crate) fn collect_expr_idents(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Ident(n, _) => _ = out.insert(n.clone()),
        Expr::Field { base: a, .. } | Expr::VersionAt { base: a, .. } | Expr::Spread(a, _) => {
            collect_expr_idents(a, out)
        }
        Expr::Index { base: a, index: b, .. } | Expr::BinOp { lhs: a, rhs: b, .. } => {
            (collect_expr_idents(a, out), collect_expr_idents(b, out)).0
        }
        Expr::Call { callee: a, args, .. }
        | Expr::Actor { callee: a, args, .. }
        | Expr::Stream { target: a, args, .. } => {
            collect_expr_idents(a, out);
            args.iter().for_each(|x| collect_expr_idents(&x.value, out));
        }
        Expr::Loop { body, ret, .. } => {
            collect_used_idents(body, out);
            ret.iter().for_each(|r| collect_expr_idents(r, out));
        }
        Expr::Sql { params, parts, .. } => {
            params.iter().for_each(|a| collect_expr_idents(&a.value, out));
            for p in parts {
                if let SqlPart::Interp(e) = p {
                    collect_expr_idents(e, out);
                }
            }
        }
        Expr::TableBlock(tb, _) => {
            out.extend(tb.base_type.iter().cloned());
            for s in &tb.sources {
                s.key.iter().for_each(|k| collect_expr_idents(k, out));
                collect_expr_idents(&s.expr, out);
            }
            tb.fields.iter().for_each(|f| collect_type_idents(&f.ty, out));
            tb.columns
                .iter()
                .for_each(|c| (collect_pat_types(&c.pat, out), collect_expr_idents(&c.value, out)).0);
            tb.inline_rows.iter().for_each(|r| collect_expr_idents(r, out));
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs.iter().for_each(|x| collect_expr_idents(x, out)),
        Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| collect_expr_idents(v, out)),
        Expr::Lit(..) => {}
    }
}
fn collect_op_and_helper_sources<'a>(op: &'a OpInfo, module: Option<&'a PyModule>) -> Vec<&'a str> {
    let root_src = match &op.symbol {
        PySymbol::Func(f) => f.source.as_str(),
        PySymbol::Class(c) => c.source.as_str(),
    };
    let mut out = vec![root_src];
    let Some(m) = module else { return out };
    let (mut seen, mut queue) = (BTreeSet::from([op.py_name.as_str()]), VecDeque::from([root_src]));
    while let Some(src) = queue.pop_front() {
        for id in
            src.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').filter(|s| crate::dag::is_ident(s))
        {
            if !seen.insert(id) {
                continue;
            }
            let next = match m.symbols.get(id) {
                Some(PySymbol::Func(f)) => Some(f.source.as_str()),
                Some(PySymbol::Class(c)) => Some(c.source.as_str()),
                None => m.globals.get(id).map(String::as_str),
            };
            if let Some(s) = next {
                (out.push(s), queue.push_back(s));
            }
        }
    }
    out
}
fn has_cache_decorator(clean: &str) -> bool {
    ["@cache", "@functools.cache", "@lru_cache", "@functools.lru_cache"].iter().any(|pat| {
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
fn tier_str(t: Tier) -> &'static str {
    match t {
        Tier::Stored => "$=",
        Tier::DiskCached => "$~=",
        Tier::Cached => "~=",
        Tier::Ephemeral => "=",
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
