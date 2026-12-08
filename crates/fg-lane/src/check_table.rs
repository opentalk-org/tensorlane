//! Table block, multi-writer schema alignment, and column/tuple-unpack checking.

use crate::ast::{ColDef, Expr, Lit, Pattern, Span, TableBlock, Tier};
use crate::check::{Checker, TableSchema};
use crate::plan::{callee_name, fmt_type, is_untyped_dict};
use crate::pyast::PyField;
use std::collections::{BTreeMap, BTreeSet};

impl Checker {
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

    pub(crate) fn check_table(&mut self, table: &str, tb: &TableBlock) -> TableSchema {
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
                        src_roots.insert(self.resolve_root(b).to_string());
                        s.writers.push(b.clone());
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
                    match crate::sql_types::infer_sql_schema_and_lineage(
                        params,
                        parts,
                        &self.report.tables,
                        &recs,
                        &self.vars,
                    ) {
                        Ok((cols, lineage)) => {
                            src_schemas.push(("sql".into(), src.span, cols.clone()));
                            s.columns.extend(cols);
                            self.apply_sql_lineage(lineage, &mut s);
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

pub(crate) fn infer_lit_ty(e: &Expr) -> &'static str {
    match e {
        Expr::Lit(Lit::Str(_), _) => "str",
        Expr::Lit(Lit::Int(_), _) => "int",
        Expr::Lit(Lit::Float(_), _) => "float",
        Expr::Lit(Lit::Bool(_), _) => "bool",
        _ => "any",
    }
}
