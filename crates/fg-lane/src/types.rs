//! `.tlane` `type` declarations, table schema expansion, and structural subtyping.

use crate::ast::{Arg, Expr, Item, Lit, SchemaField, Span, TableBlock, TypeBody, TypeDecl, TypeExpr};
use crate::check::{CheckReport, Diag, OpInfo, TableSchema};
use crate::dag::{find_top, split_top};
use crate::lexer::TokenKind;
use crate::parser::{ParseError, Parser};
use crate::plan::fmt_type;
use crate::pyast::PyField;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

impl Parser {
    /// Parse `type Name { field: Type, ... }` or `type Alias = A | B | ...`.
    pub(crate) fn parse_type_decl(&mut self) -> Result<Item, ParseError> {
        let start = self.expect(&TokenKind::Type)?.span;
        let (name, _) = self.expect_ident()?;
        if self.eat(&TokenKind::Eq) {
            let (first, mut end) = self.expect_ident()?;
            let mut variants = vec![first];
            while self.eat(&TokenKind::Pipe) {
                let (v, vspan) = self.expect_ident()?;
                variants.push(v);
                end = vspan;
            }
            return Ok(Item::Type(TypeDecl {
                name,
                body: TypeBody::Union(variants),
                span: start.merge(end),
            }));
        }
        if !self.eat(&TokenKind::LBrace) {
            let tok = self.peek();
            return Err(ParseError::at(
                tok.span,
                format!("expected '{{' or '=' after type name '{name}', found {:?}", tok.kind),
            ));
        }
        let mut fields = Vec::new();
        while !self.at(&TokenKind::RBrace) {
            while self.eat(&TokenKind::Semi) || self.eat(&TokenKind::Comma) {}
            if self.at(&TokenKind::RBrace) {
                break;
            }
            let (fname, fspan) = self.expect_name()?;
            self.expect(&TokenKind::Colon)?;
            let (ty, ty_end) = self.parse_type_expr()?;
            fields.push(SchemaField { name: fname, ty, span: fspan.merge(ty_end) });
            let _ = self.eat(&TokenKind::Comma) || self.eat(&TokenKind::Semi);
        }
        let end = self.expect(&TokenKind::RBrace)?.span;
        Ok(Item::Type(TypeDecl { name, body: TypeBody::Record(fields), span: start.merge(end) }))
    }

    /// Parse a `.tlane` type expression: `str`, `list[T]`, `dict[K, V]`, `T?`.
    pub(crate) fn parse_type_expr(&mut self) -> Result<(TypeExpr, Span), ParseError> {
        let (name, mut end) = self.expect_ident()?;
        let mut ty = if name == "list" && self.eat(&TokenKind::LBracket) {
            let (inner, _) = self.parse_type_expr()?;
            end = self.expect(&TokenKind::RBracket)?.span;
            TypeExpr::List(Box::new(inner))
        } else if name == "dict" && self.eat(&TokenKind::LBracket) {
            let (k, _) = self.parse_type_expr()?;
            self.expect(&TokenKind::Comma)?;
            let (v, _) = self.parse_type_expr()?;
            end = self.expect(&TokenKind::RBracket)?.span;
            TypeExpr::Dict(Box::new(k), Box::new(v))
        } else {
            TypeExpr::Named(name)
        };
        if self.eat(&TokenKind::Question) {
            end = self.tokens[self.pos - 1].span;
            ty = TypeExpr::Optional(Box::new(ty));
        }
        Ok((ty, end))
    }

    /// Parse `TypeName { ... }` table schema binding after `let t $~= TypeName`.
    pub(crate) fn maybe_parse_typed_table(&mut self, value: &mut Expr) -> Result<(), ParseError> {
        let Expr::Ident(ref type_name, id_span) = *value else { return Ok(()) };
        if !self.at(&TokenKind::LBrace) {
            return Ok(());
        }
        let base_name = type_name.clone();
        self.bump();
        let mut tbl = self.finish_table_block(id_span, Vec::new())?;
        if let Expr::TableBlock(ref mut tb, _) = tbl {
            tb.base_type = Some(base_name);
        }
        *value = tbl;
        Ok(())
    }
}

/// Expand `let t $~= TypeName` and `let t $~= TypeName { ... }` using resolved `TypeDecl::Record`s.
pub(crate) fn expand_type_bindings(items: &mut [Item]) {
    let mut records: HashMap<String, Vec<SchemaField>> = HashMap::new();
    for item in items.iter() {
        if let Item::Type(TypeDecl { name, body: TypeBody::Record(fields), .. }) = item {
            records.insert(name.clone(), fields.clone());
        }
    }
    if records.is_empty() {
        return;
    }
    expand_items_with_records(items, &records);
}

fn expand_items_with_records(items: &mut [Item], records: &HashMap<String, Vec<SchemaField>>) {
    for item in items.iter_mut() {
        let Item::Let { value, .. } = item else { continue };
        match value {
            Expr::Ident(name, sp) if records.contains_key(name) => {
                let fields = records[name].clone();
                *value = Expr::TableBlock(TableBlock { fields, ..Default::default() }, *sp);
            }
            Expr::TableBlock(tb, _) => {
                if let Some(base) = tb.base_type.take()
                    && let Some(rec_fields) = records.get(&base)
                {
                    let existing: HashSet<&str> = tb.fields.iter().map(|f| f.name.as_str()).collect();
                    let mut merged: Vec<SchemaField> =
                        rec_fields.iter().filter(|f| !existing.contains(f.name.as_str())).cloned().collect();
                    merged.append(&mut tb.fields);
                    tb.fields = merged;
                }
            }
            Expr::Loop { body, .. } => expand_items_with_records(body, records),
            _ => {}
        }
    }
}

/// Register `.tlane` `type Name { ... }` records and reject `dict`/`dict[...]` or undeclared custom types.
pub(crate) fn register_type_decls(items: &[Item], report: &mut CheckReport, diags: &mut Vec<Diag>) {
    let mut declared: HashSet<&str> = HashSet::new();
    for item in items {
        if let Item::Type(TypeDecl { name, body, .. }) = item {
            declared.insert(name.as_str());
            if let TypeBody::Record(fields) = body {
                let py_fields = fields
                    .iter()
                    .map(|f| PyField { name: f.name.clone(), annotation: fmt_type(&f.ty) })
                    .collect();
                report.records.insert(name.clone(), py_fields);
            }
        }
    }
    validate_item_types(items, &declared, report, diags);
}

fn validate_item_types(
    items: &[Item],
    declared: &HashSet<&str>,
    report: &mut CheckReport,
    diags: &mut Vec<Diag>,
) {
    let mut type_map: BTreeMap<&str, &TypeDecl> = BTreeMap::new();
    for item in items {
        if let Item::Type(td) = item {
            type_map.insert(td.name.as_str(), td);
        }
    }
    for item in items {
        match item {
            Item::Type(TypeDecl { name, body: TypeBody::Record(fs), span }) => {
                if fs.len() == 1 {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' has only 1 field ('{}') — return/pass the primitive directly instead of a 1-field wrapper struct",
                            fs[0].name
                        ),
                    });
                }
                let has_status = fs.iter().any(|f| f.name == "status");
                let has_err = fs.iter().any(|f| matches!(f.name.as_str(), "error" | "reason"));
                if has_status && has_err {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' embeds status/error/reason wrapper fields — filter invalid rows in SQL and let real errors raise into fg.errors"
                        ),
                    });
                }
                let mut visiting = HashSet::new();
                let depth = type_depth(name, &type_map, &mut visiting);
                if depth > 2 {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' has nesting depth {depth} (max 2) — flatten nested structs or normalize list[Struct] into a separate table"
                        ),
                    });
                }
                let heavy: Vec<String> = fs
                    .iter()
                    .filter(|f| is_heavy_field_type(&f.ty))
                    .map(|f| format!("{}: {}", f.name, fmt_type(&f.ty)))
                    .collect();
                let other_count = fs.len().saturating_sub(heavy.len());
                if !heavy.is_empty() && other_count >= 4 {
                    report.warnings.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' mixes heavy payload field(s) ({}) with {other_count} other fields — consider sibling table columns so Lance column pruning and per-cell cache keys stay independent",
                            heavy.join(", "),
                        ),
                    });
                }
                fs.iter().for_each(|f| validate_type_expr(&f.ty, f.span, false, true, declared, diags));
            }
            Item::Let { value: Expr::TableBlock(tb, _), .. } => {
                tb.fields
                    .iter()
                    .for_each(|f| validate_type_expr(&f.ty, f.span, false, false, declared, diags));
            }
            Item::Let { value: Expr::Loop { body, .. }, .. } => {
                validate_item_types(body, declared, report, diags)
            }
            _ => {}
        }
    }
}

fn type_depth(name: &str, types: &BTreeMap<&str, &TypeDecl>, visiting: &mut HashSet<String>) -> usize {
    if !visiting.insert(name.to_string()) {
        return 1;
    }
    let depth = match types.get(name) {
        Some(TypeDecl { body: TypeBody::Record(fs), .. }) => {
            1 + fs.iter().map(|f| expr_depth(&f.ty, types, visiting)).max().unwrap_or(0)
        }
        Some(TypeDecl { body: TypeBody::Union(vs), .. }) => {
            vs.iter().map(|v| type_depth(v, types, visiting)).max().unwrap_or(1)
        }
        None => 0,
    };
    visiting.remove(name);
    depth
}

fn expr_depth(ty: &TypeExpr, types: &BTreeMap<&str, &TypeDecl>, visiting: &mut HashSet<String>) -> usize {
    match ty {
        TypeExpr::Optional(inner) => expr_depth(inner, types, visiting),
        TypeExpr::List(inner) => match inner.as_ref() {
            TypeExpr::List(_) => 1 + expr_depth(inner, types, visiting),
            _ => expr_depth(inner, types, visiting),
        },
        TypeExpr::Dict(k, v) => expr_depth(k, types, visiting).max(expr_depth(v, types, visiting)),
        TypeExpr::Named(n) => {
            let tail = n.rsplit_once('.').map_or(n.as_str(), |(_, t)| t);
            if types.contains_key(n.as_str()) {
                type_depth(n.as_str(), types, visiting)
            } else if types.contains_key(tail) {
                type_depth(tail, types, visiting)
            } else {
                0
            }
        }
    }
}

fn is_heavy_field_type(ty: &TypeExpr) -> bool {
    match ty {
        TypeExpr::Optional(inner) => is_heavy_field_type(inner),
        TypeExpr::Named(n) => matches!(n.as_str(), "blob" | "bytes" | "path" | "Path" | "tensor"),
        _ => false,
    }
}

fn validate_type_expr(
    ty: &TypeExpr,
    span: Span,
    nested: bool,
    in_type_decl: bool,
    declared: &HashSet<&str>,
    diags: &mut Vec<Diag>,
) {
    let bad_dict = || Diag {
        span,
        message:
            "nested or list-wrapped dict is not allowed — declare a named 'type Name { ... }' record instead"
                .into(),
    };
    match ty {
        TypeExpr::Dict(_, _) if nested => diags.push(bad_dict()),
        TypeExpr::Dict(k, v) => {
            validate_type_expr(k, span, true, in_type_decl, declared, diags);
            validate_type_expr(v, span, true, in_type_decl, declared, diags);
        }
        TypeExpr::List(i) => validate_type_expr(i, span, true, in_type_decl, declared, diags),
        TypeExpr::Optional(i) => validate_type_expr(i, span, nested, in_type_decl, declared, diags),
        TypeExpr::Named(n) if n == "dict" && (nested || in_type_decl) => {
            if nested {
                diags.push(bad_dict());
            } else {
                diags.push(Diag {
                    span,
                    message: "bare 'dict' is not allowed — use 'dict[K, V]' with typed key/value or declare a named 'type Name { ... }' record".into(),
                });
            }
        }
        TypeExpr::Named(n) if in_type_decl && matches!(n.as_str(), "any" | "Any") => {
            diags.push(Diag {
                span,
                message: "untyped 'any' is not allowed in type declarations — use a concrete type, 'json', or a named 'type Name { ... }' record".into(),
            });
        }
        TypeExpr::Named(n) => {
            let tail = n.rsplit_once('.').map_or(n.as_str(), |(_, t)| t);
            let builtin = matches!(
                n.as_str(),
                "str"
                    | "int"
                    | "float"
                    | "bool"
                    | "bytes"
                    | "blob"
                    | "json"
                    | "tensor"
                    | "dict"
                    | "any"
                    | "none"
                    | "None"
                    | "path"
                    | "Path"
                    | "timestamp"
                    | "date"
            );
            if !builtin && !declared.contains(n.as_str()) && !declared.contains(tail) {
                diags.push(Diag { span, message: format!("undeclared custom type '{n}' — declare 'type {tail} {{ ... }}' in .tlane and run 'fg codegen'") });
            }
        }
    }
}

/// Check structural subtyping: every required field in `expected_fields` must exist in
/// `actual_fields` with a compatible type. Extra fields and different type names are allowed.
pub fn check_structural_compat(
    actual_fields: &[PyField],
    expected_fields: &[PyField],
) -> Result<(), Vec<String>> {
    let actual_map: HashMap<&str, &str> =
        actual_fields.iter().map(|f| (f.name.as_str(), f.annotation.as_str())).collect();
    let mut errors = Vec::new();
    for exp in expected_fields {
        let exp_opt = is_optional_type(&exp.annotation);
        match actual_map.get(exp.name.as_str()) {
            None if !exp_opt => {
                errors.push(format!("missing required field '{}' (expected '{}')", exp.name, exp.annotation));
            }
            Some(&act_ty) if !types_compatible(act_ty, &exp.annotation) => {
                errors.push(format!(
                    "field '{}' has incompatible type '{}', expected '{}'",
                    exp.name, act_ty, exp.annotation
                ));
            }
            _ => {}
        }
    }
    if errors.is_empty() { Ok(()) } else { Err(errors) }
}

/// Check structural compatibility of table/record arguments passed to a Python op.
pub(crate) fn check_call_structural(
    report: &CheckReport,
    mod_records: &BTreeMap<String, Vec<PyField>>,
    cur_table: Option<(&str, &TableSchema)>,
    op: &OpInfo,
    args: &[Arg],
    diags: &mut Vec<Diag>,
) {
    let find_table = |tbl: &str| {
        cur_table
            .and_then(|(n, s)| (n == tbl).then_some(s))
            .or_else(|| report.tables.get(tbl))
            .filter(|t| !t.is_open)
    };
    let params = op.symbol.params();
    for (i, a) in args.iter().enumerate() {
        let p = a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw));
        let Some(param) = p else { continue };
        let Some(ann) = param.annotation.as_deref() else { continue };
        let (actual_fields, expected_name) = match &a.value {
            Expr::Stream { target, .. } => {
                let Expr::Ident(tbl, _) = target.as_ref() else { continue };
                let Some(ts) = find_table(tbl) else { continue };
                let Some(inner) = unwrap_stream_elem(ann) else { continue };
                (table_to_fields(&ts.columns), inner)
            }
            Expr::Ident(tbl, _) => {
                let Some(ts) = find_table(tbl) else { continue };
                (table_to_fields(&ts.columns), unwrap_optional(ann).1)
            }
            Expr::Record(pairs, _) => {
                let fs = pairs
                    .iter()
                    .map(|(k, v)| PyField { name: k.clone(), annotation: infer_expr_ty(v).into() })
                    .collect();
                (fs, unwrap_optional(ann).1)
            }
            _ => continue,
        };
        let Some(expected_fields) =
            mod_records.get(expected_name).or_else(|| report.records.get(expected_name))
        else {
            continue;
        };
        if let Err(errs) = check_structural_compat(&actual_fields, expected_fields) {
            for e in errs {
                diags.push(Diag {
                    span: a.span,
                    message: format!("argument '{}' of '{}': {e}", param.name, op.local_name),
                });
            }
        }
    }
}

fn table_to_fields(cols: &BTreeMap<String, String>) -> Vec<PyField> {
    cols.iter().map(|(k, v)| PyField { name: k.clone(), annotation: v.clone() }).collect()
}

fn unwrap_stream_elem(ann: &str) -> Option<&str> {
    let s = ann.trim();
    for wrap in ["Iterator[", "Iterable[", "Generator[", "Sequence[", "list[", "List["] {
        if let Some(inner) = s.strip_prefix(wrap).and_then(|r| r.strip_suffix(']')) {
            return Some(unwrap_optional(split_top(inner, ',').first()?.trim()).1);
        }
    }
    None
}

fn is_optional_type(ty: &str) -> bool {
    unwrap_optional(ty).0
}

fn unwrap_optional(ty: &str) -> (bool, &str) {
    let s = ty.trim();
    if let Some(inner) = s.strip_prefix("NotRequired[").and_then(|r| r.strip_suffix(']')) {
        return (true, unwrap_optional(inner).1);
    }
    if let Some(inner) = s.strip_suffix('?') {
        return (true, inner.trim());
    }
    if let Some(inner) = s.strip_prefix("Optional[").and_then(|r| r.strip_suffix(']')) {
        return (true, inner.trim());
    }
    let parts = split_top(s, '|');
    if parts.len() == 2 {
        let (a, b) = (parts[0].trim(), parts[1].trim());
        if a == "None" {
            return (true, b);
        }
        if b == "None" {
            return (true, a);
        }
    }
    (false, s)
}

pub(crate) fn types_compatible(actual: &str, expected: &str) -> bool {
    let (a_opt, a_in) = unwrap_optional(actual);
    let (e_opt, e_in) = unwrap_optional(expected);
    if is_any(a_in) || is_any(e_in) {
        return true;
    }
    if a_opt && !e_opt {
        return false;
    }
    inner_compatible(a_in, e_in)
}

fn inner_compatible(a: &str, e: &str) -> bool {
    let (ca, ce) = (canon_prim(a), canon_prim(e));
    if ca == ce || (ca == "int" && ce == "float") {
        return true;
    }
    if let (Some(ai), Some(ei)) = (unwrap_list(a), unwrap_list(e)) {
        return types_compatible(ai, ei);
    }
    if let (Some((ak, av)), Some((ek, ev))) = (unwrap_dict(a), unwrap_dict(e)) {
        return types_compatible(ak, ek) && types_compatible(av, ev);
    }
    false
}

fn is_any(t: &str) -> bool {
    matches!(t.trim(), "any" | "Any" | "object" | "json")
}

fn canon_prim(t: &str) -> &str {
    match t.trim() {
        "blob" | "bytes" | "path" | "Path" | "pathlib.Path" | "Blob" | "fg.Blob" => "bytes",
        "tensor" | "np.ndarray" | "numpy.ndarray" | "ndarray" | "torch.Tensor" | "Tensor" => "tensor",
        other => other,
    }
}

fn unwrap_list(t: &str) -> Option<&str> {
    let s = t.trim();
    for wrap in ["list[", "List[", "Sequence["] {
        if let Some(inner) = s.strip_prefix(wrap).and_then(|r| r.strip_suffix(']')) {
            return Some(inner.trim());
        }
    }
    None
}

fn unwrap_dict(t: &str) -> Option<(&str, &str)> {
    let s = t.trim();
    for wrap in ["dict[", "Dict[", "Mapping["] {
        if let Some(inner) = s.strip_prefix(wrap).and_then(|r| r.strip_suffix(']')) {
            let parts = split_top(inner, ',');
            if parts.len() == 2 {
                return Some((parts[0].trim(), parts[1].trim()));
            }
        }
    }
    None
}

fn infer_expr_ty(e: &Expr) -> &'static str {
    match e {
        Expr::Lit(Lit::Str(_), _) => "str",
        Expr::Lit(Lit::Int(_), _) => "int",
        Expr::Lit(Lit::Float(_), _) => "float",
        Expr::Lit(Lit::Bool(_), _) => "bool",
        _ => "any",
    }
}

/// Extract non-builtin custom type names referenced in a Python annotation that are not
/// declared via `.tlane` `type Name { ... }`.
pub(crate) fn undeclared_py_types(ann: &str, tlane_types: &BTreeSet<String>) -> Vec<String> {
    let mut out = Vec::new();
    collect_undeclared_py(ann, tlane_types, &mut out);
    out
}

fn collect_undeclared_py(ann: &str, tlane_types: &BTreeSet<String>, out: &mut Vec<String>) {
    let s = ann.trim().trim_matches(|c| matches!(c, '"' | '\'')).trim();
    if s.is_empty() {
        return;
    }
    let parts = split_top(s, '|');
    if parts.len() > 1 {
        for p in parts {
            collect_undeclared_py(p, tlane_types, out);
        }
        return;
    }
    if let Some(inner) = s.strip_suffix('?') {
        collect_undeclared_py(inner, tlane_types, out);
        return;
    }
    if let Some(k) = find_top(s, '[', 0)
        && s.ends_with(']')
    {
        let head = s[..k].trim();
        let head_tail = head.rsplit_once('.').map_or(head, |(_, t)| t);
        let args = &s[k + 1..s.len() - 1];
        if matches!(head_tail, "Literal" | "Final" | "Callable") {
            return;
        }
        if head_tail == "Annotated" {
            if let Some(first) = split_top(args, ',').first() {
                collect_undeclared_py(first, tlane_types, out);
            }
            return;
        }
        for arg in split_top(args, ',') {
            collect_undeclared_py(arg, tlane_types, out);
        }
        return;
    }
    let tail = s.rsplit_once('.').map_or(s, |(_, t)| t).trim();
    if tail.is_empty() || is_py_builtin_type(tail) || tlane_types.contains(tail) || tlane_types.contains(s) {
        return;
    }
    if !out.iter().any(|x| x == tail) {
        out.push(tail.to_string());
    }
}

fn is_py_builtin_type(t: &str) -> bool {
    matches!(
        t,
        "str"
            | "int"
            | "float"
            | "bool"
            | "bytes"
            | "bytearray"
            | "memoryview"
            | "None"
            | "none"
            | "Path"
            | "PurePath"
            | "path"
            | "Blob"
            | "blob"
            | "Tensor"
            | "tensor"
            | "Json"
            | "json"
            | "ndarray"
            | "NDArray"
            | "ArrayLike"
            | "dict"
            | "Dict"
            | "Mapping"
            | "list"
            | "List"
            | "Sequence"
            | "Iterable"
            | "Iterator"
            | "AsyncIterator"
            | "AsyncIterable"
            | "Generator"
            | "AsyncGenerator"
            | "tuple"
            | "Tuple"
            | "set"
            | "Set"
            | "frozenset"
            | "Optional"
            | "Union"
            | "Any"
            | "any"
            | "object"
            | "Self"
            | "..."
            | "datetime"
            | "date"
            | "time"
            | "timedelta"
            | "timestamp"
            | "UUID"
            | "Decimal"
            | "Callable"
    )
}

/// Detect 1-letter SQL table aliases after `FROM ${...}` / `JOIN ${...}` (e.g. `FROM ${t} s`).
pub(crate) fn find_single_letter_sql_alias(parts: &[crate::ast::SqlPart]) -> Option<String> {
    use crate::ast::SqlPart;
    for (idx, part) in parts.iter().enumerate() {
        let SqlPart::Text(prev) = part else { continue };
        let Some(SqlPart::Interp(_)) = parts.get(idx + 1) else { continue };
        let Some(SqlPart::Text(after)) = parts.get(idx + 2) else { continue };
        let last_kw = prev.split_whitespace().last().unwrap_or("").to_ascii_uppercase();
        if last_kw != "FROM" && last_kw != "JOIN" {
            continue;
        }
        let mut toks = after.split_whitespace();
        let first = toks.next().unwrap_or("");
        let cand = if first.eq_ignore_ascii_case("AS") { toks.next().unwrap_or("") } else { first };
        let ident = cand.trim_end_matches(|c: char| ",);".contains(c));
        if ident.len() == 1 && ident.as_bytes()[0].is_ascii_alphabetic() {
            return Some(ident.to_owned());
        }
    }
    None
}
