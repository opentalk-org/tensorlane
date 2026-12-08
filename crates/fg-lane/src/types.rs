//! `.tlane` `type` declarations, table schema expansion, and structural subtyping.
use crate::ast::{Expr, Item, SchemaField, Span, TableBlock, TypeBody, TypeDecl, TypeExpr};
use crate::check::{CheckReport, Diag};
use crate::lexer::TokenKind;
use crate::parser::{ParseError, Parser};
use crate::plan::fmt_type;
use crate::pyast::PyField;
pub use crate::types_compat::check_structural_compat;
pub(crate) use crate::types_compat::{
    check_call_structural, find_single_letter_sql_alias, types_compatible, undeclared_py_types,
};
use std::collections::{BTreeMap, HashMap, HashSet};

const TLANE_BUILTINS: &str =
    "str int float bool bytes blob json tensor dict any none None path Path timestamp date";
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
        let true = self.at(&TokenKind::LBrace) else { return Ok(()) };
        let base_name = type_name.clone();
        self.bump();
        let mut tbl = self.finish_table_block(id_span, Vec::new())?;
        if let Expr::TableBlock(ref mut tb, _) = tbl {
            tb.base_type = Some(base_name);
        }
        (*value = tbl, Ok(())).1
    }
}
/// Expand `let t $~= TypeName` and `let t $~= TypeName { ... }` using resolved `TypeDecl::Record`s.
pub(crate) fn expand_type_bindings(items: &mut [Item]) {
    let records: HashMap<String, Vec<SchemaField>> = items
        .iter()
        .filter_map(|i| match i {
            Item::Type(TypeDecl { name, body: TypeBody::Record(fs), .. }) => Some((name.clone(), fs.clone())),
            _ => None,
        })
        .collect();
    if !records.is_empty() {
        expand_items_with_records(items, &records);
    }
}
fn expand_items_with_records(items: &mut [Item], records: &HashMap<String, Vec<SchemaField>>) {
    for item in items.iter_mut() {
        let Item::Let { value, .. } = item else { continue };
        match value {
            Expr::Ident(name, sp) if records.contains_key(name) => {
                *value =
                    Expr::TableBlock(TableBlock { fields: records[name].clone(), ..Default::default() }, *sp);
            }
            Expr::TableBlock(tb, _) => {
                if let Some(base) = tb.base_type.take()
                    && let Some(rec_fields) = records.get(&base)
                {
                    let existing: HashSet<&str> = tb.fields.iter().map(|f| f.name.as_str()).collect();
                    let mut merged: Vec<_> =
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
    let mut declared = HashSet::new();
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
    let type_map: BTreeMap<&str, &TypeDecl> = items
        .iter()
        .filter_map(|i| match i {
            Item::Type(td) => Some((td.name.as_str(), td)),
            _ => None,
        })
        .collect();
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
                if fs.iter().any(|f| f.name == "status")
                    && fs.iter().any(|f| matches!(f.name.as_str(), "error" | "reason"))
                {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' embeds status/error/reason wrapper fields — filter invalid rows in SQL and let real errors raise into fg.errors"
                        ),
                    });
                }
                let depth = type_depth(name, &type_map, &mut HashSet::new());
                if depth > 2 {
                    diags.push(Diag {
                        span: *span,
                        message: format!(
                            "type '{name}' has nesting depth {depth} (max 2) — flatten nested structs or normalize list[Struct] into a separate table"
                        ),
                    });
                }
                let heavy: Vec<_> = fs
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
            Item::Let { value: Expr::TableBlock(tb, _), .. } => tb
                .fields
                .iter()
                .for_each(|f| validate_type_expr(&f.ty, f.span, false, false, declared, diags)),
            Item::Let { value: Expr::Loop { body, .. }, .. } => {
                validate_item_types(body, declared, report, diags)
            }
            _ => {}
        }
    }
}
fn type_depth(name: &str, types: &BTreeMap<&str, &TypeDecl>, visiting: &mut HashSet<String>) -> usize {
    let true = visiting.insert(name.to_string()) else { return 1 };
    let depth = match types.get(name) {
        Some(TypeDecl { body: TypeBody::Record(fs), .. }) => {
            1 + fs.iter().map(|f| expr_depth(&f.ty, types, visiting)).max().unwrap_or(0)
        }
        Some(TypeDecl { body: TypeBody::Union(vs), .. }) => {
            vs.iter().map(|v| type_depth(v, types, visiting)).max().unwrap_or(1)
        }
        None => 0,
    };
    (visiting.remove(name), depth).1
}
fn expr_depth(ty: &TypeExpr, types: &BTreeMap<&str, &TypeDecl>, visiting: &mut HashSet<String>) -> usize {
    match ty {
        TypeExpr::Optional(inner) => expr_depth(inner, types, visiting),
        TypeExpr::List(inner) => {
            usize::from(matches!(inner.as_ref(), TypeExpr::List(_))) + expr_depth(inner, types, visiting)
        }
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
        TypeExpr::Named(n) if n == "dict" && (nested || in_type_decl) => diags.push(if nested {
            bad_dict()
        } else {
            Diag {
                span,
                message: "bare 'dict' is not allowed — use 'dict[K, V]' with typed key/value or declare a named 'type Name { ... }' record".into(),
            }
        }),
        TypeExpr::Named(n) if in_type_decl && matches!(n.as_str(), "any" | "Any") => diags.push(Diag {
            span,
            message: "untyped 'any' is not allowed in type declarations — use a concrete type, 'json', or a named 'type Name { ... }' record".into(),
        }),
        TypeExpr::Named(n) => {
            let tail = n.rsplit_once('.').map_or(n.as_str(), |(_, t)| t);
            if !TLANE_BUILTINS.split(' ').any(|b| b == n.as_str())
                && !declared.contains(n.as_str())
                && !declared.contains(tail)
            {
                diags.push(Diag {
                    span,
                    message: format!("undeclared custom type '{n}' — declare 'type {tail} {{ ... }}' in .tlane and run 'fg codegen'"),
                });
            }
        }
    }
}
