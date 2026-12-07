//! Pure-Python types file generator (`fg codegen`) from `.tlane` `type` declarations.

use crate::ast::{Item, TypeBody, TypeDecl, TypeExpr};
use crate::resolve::{Error as ResolveError, load_project};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Python record emission style for `fg codegen`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum CodegenStyle {
    #[default]
    Dataclass,
    TypedDict,
}

impl CodegenStyle {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "dataclass" => Ok(Self::Dataclass),
            "typeddict" => Ok(Self::TypedDict),
            other => Err(format!("unknown codegen style '{other}' (expected 'dataclass' or 'typeddict')")),
        }
    }
}

/// Errors produced by `fg codegen`.
#[derive(Debug, Error)]
pub enum CodegenError {
    #[error(transparent)]
    Resolve(#[from] ResolveError),
    #[error("I/O error writing {path}: {source}")]
    Io { path: PathBuf, source: std::io::Error },
}

/// Summary returned by [`generate_python_file`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodegenReport {
    pub out_file: PathBuf,
    pub type_count: usize,
}

/// Walk `entry` and all transitive `import`ed `.tlane` files and generate a single Python types file.
pub fn generate_python_file(
    entry: &Path,
    out_file: &Path,
    style: CodegenStyle,
) -> Result<CodegenReport, CodegenError> {
    let resolved = load_project(entry)?;
    let decls = collect_and_sort_types(&resolved.items);
    if let Some(parent) = out_file.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|source| CodegenError::Io { path: parent.to_path_buf(), source })?;
    }
    write_file(out_file, &render_types_py(&decls, style))?;
    Ok(CodegenReport { out_file: out_file.to_path_buf(), type_count: decls.len() })
}

/// Deduplicate and topologically sort `TypeDecl` items (records before unions and dependents).
pub fn collect_and_sort_types(items: &[Item]) -> Vec<TypeDecl> {
    let mut by_name: BTreeMap<String, TypeDecl> = BTreeMap::new();
    let mut order_seen: Vec<String> = Vec::new();
    for item in items {
        if let Item::Type(td) = item
            && !by_name.contains_key(&td.name)
        {
            order_seen.push(td.name.clone());
            by_name.insert(td.name.clone(), td.clone());
        }
    }
    let known: BTreeSet<&str> = by_name.keys().map(String::as_str).collect();
    let mut deps: HashMap<String, Vec<String>> = HashMap::new();
    for (name, td) in &by_name {
        let mut refs = Vec::new();
        match &td.body {
            TypeBody::Record(fields) => {
                for f in fields {
                    collect_type_refs(&f.ty, &known, &mut refs);
                }
            }
            TypeBody::Union(variants) => {
                for v in variants {
                    if known.contains(v.as_str()) {
                        refs.push(v.clone());
                    }
                }
            }
        }
        refs.retain(|r| r != name);
        deps.insert(name.clone(), refs);
    }

    // Visit records before unions so independent records precede union aliases.
    let mut roots: Vec<String> =
        order_seen.iter().filter(|n| matches!(by_name[*n].body, TypeBody::Record(_))).cloned().collect();
    roots.extend(order_seen.iter().filter(|n| matches!(by_name[*n].body, TypeBody::Union(_))).cloned());

    let (mut visited, mut visiting, mut out) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    for root in roots {
        topo_visit(&root, &by_name, &deps, &mut visited, &mut visiting, &mut out);
    }
    out
}

fn topo_visit(
    name: &str,
    by_name: &BTreeMap<String, TypeDecl>,
    deps: &HashMap<String, Vec<String>>,
    visited: &mut BTreeSet<String>,
    visiting: &mut BTreeSet<String>,
    out: &mut Vec<TypeDecl>,
) {
    if visited.contains(name) || visiting.contains(name) {
        return;
    }
    visiting.insert(name.to_string());
    if let Some(ds) = deps.get(name) {
        for d in ds {
            topo_visit(d, by_name, deps, visited, visiting, out);
        }
    }
    visiting.remove(name);
    visited.insert(name.to_string());
    if let Some(td) = by_name.get(name) {
        out.push(td.clone());
    }
}

fn collect_type_refs(ty: &TypeExpr, known: &BTreeSet<&str>, out: &mut Vec<String>) {
    match ty {
        TypeExpr::Named(n) if known.contains(n.as_str()) => out.push(n.clone()),
        TypeExpr::List(inner) | TypeExpr::Optional(inner) => collect_type_refs(inner, known, out),
        TypeExpr::Dict(k, v) => {
            collect_type_refs(k, known, out);
            collect_type_refs(v, known, out);
        }
        TypeExpr::Named(_) => {}
    }
}

/// Render `<pkg>/types.py` source for a sorted list of `TypeDecl`s.
pub fn render_types_py(decls: &[TypeDecl], style: CodegenStyle) -> String {
    let has_records = decls.iter().any(|d| matches!(d.body, TypeBody::Record(_)));
    let has_unions = decls.iter().any(|d| matches!(d.body, TypeBody::Union(_)));
    let uses_any = decls.iter().any(|d| match &d.body {
        TypeBody::Record(fs) => fs.iter().any(|f| type_uses_any(&f.ty)),
        TypeBody::Union(_) => false,
    });
    let uses_path = decls.iter().any(|d| match &d.body {
        TypeBody::Record(fs) => fs.iter().any(|f| type_uses_path(&f.ty)),
        TypeBody::Union(_) => false,
    });

    let mut out = String::from(
        "\"\"\"Generated by fg codegen. Do not edit manually.\"\"\"\n\nfrom __future__ import annotations\n",
    );
    let mut has_imports = false;
    if has_records && style == CodegenStyle::Dataclass {
        out.push_str("\nfrom dataclasses import dataclass\n");
        has_imports = true;
    }
    if uses_path {
        if !has_imports {
            out.push('\n');
            has_imports = true;
        }
        out.push_str("from pathlib import Path\n");
    }
    let mut typing_imports = Vec::new();
    if uses_any {
        typing_imports.push("Any");
    }
    if has_unions {
        typing_imports.push("TypeAlias");
    }
    if has_records && style == CodegenStyle::Dataclass {
        typing_imports.push("ClassVar");
    }
    if has_records && style == CodegenStyle::TypedDict {
        typing_imports.push("TypedDict");
    }
    if !typing_imports.is_empty() {
        if !has_imports {
            out.push('\n');
        }
        out.push_str(&format!("from typing import {}\n", typing_imports.join(", ")));
    }

    for td in decls {
        out.push_str("\n\n");
        match &td.body {
            TypeBody::Record(fields) => {
                let hash = schema_hash(fields);
                match style {
                    CodegenStyle::Dataclass => {
                        out.push_str(&format!("@dataclass\nclass {}:\n", td.name));
                        out.push_str(&format!("    __fg_schema_hash__: ClassVar[str] = \"{hash}\"\n"));
                        let (opt, req): (Vec<_>, Vec<_>) =
                            fields.iter().partition(|f| matches!(f.ty, TypeExpr::Optional(_)));
                        for f in req {
                            out.push_str(&format!("    {}: {}\n", f.name, py_type(&f.ty)));
                        }
                        for f in opt {
                            out.push_str(&format!("    {}: {} = None\n", f.name, py_type(&f.ty)));
                        }
                    }
                    CodegenStyle::TypedDict => {
                        out.push_str(&format!("class {}(TypedDict):\n", td.name));
                        if fields.is_empty() {
                            out.push_str("    pass\n");
                        } else {
                            for f in fields {
                                out.push_str(&format!("    {}: {}\n", f.name, py_type(&f.ty)));
                            }
                        }
                        out.push_str(&format!("\n_FG_SCHEMA_HASH_{} = \"{hash}\"\n", td.name));
                    }
                }
            }
            TypeBody::Union(variants) => {
                out.push_str(&format!("{}: TypeAlias = {}\n", td.name, variants.join(" | ")));
            }
        }
    }
    out
}

/// Compute a deterministic 16-hex-char BLAKE3 schema hash from sorted `(field_name, field_type)` pairs.
pub fn schema_hash(fields: &[crate::ast::SchemaField]) -> String {
    let mut pairs: Vec<(&str, String)> =
        fields.iter().map(|f| (f.name.as_str(), crate::plan::fmt_type(&f.ty))).collect();
    pairs.sort();
    let mut h = blake3::Hasher::new();
    for (name, ty) in &pairs {
        h.update(name.as_bytes());
        h.update(b":");
        h.update(ty.as_bytes());
        h.update(b"\n");
    }
    h.finalize().to_hex()[..16].to_string()
}

fn py_type(ty: &TypeExpr) -> String {
    match ty {
        TypeExpr::Named(n) => match n.as_str() {
            "str" => "str".into(),
            "int" => "int".into(),
            "float" => "float".into(),
            "bool" => "bool".into(),
            "blob" | "bytes" => "bytes".into(),
            "path" | "Path" => "Path".into(),
            "any" | "Any" | "json" | "tensor" => "Any".into(),
            other => other.into(),
        },
        TypeExpr::List(inner) => format!("list[{}]", py_type(inner)),
        TypeExpr::Dict(k, v) => format!("dict[{}, {}]", py_type(k), py_type(v)),
        TypeExpr::Optional(inner) => format!("{} | None", py_type(inner)),
    }
}

fn type_uses_any(ty: &TypeExpr) -> bool {
    match ty {
        TypeExpr::Named(n) => matches!(n.as_str(), "any" | "Any" | "json" | "tensor"),
        TypeExpr::List(inner) | TypeExpr::Optional(inner) => type_uses_any(inner),
        TypeExpr::Dict(k, v) => type_uses_any(k) || type_uses_any(v),
    }
}

fn type_uses_path(ty: &TypeExpr) -> bool {
    match ty {
        TypeExpr::Named(n) => matches!(n.as_str(), "path" | "Path"),
        TypeExpr::List(inner) | TypeExpr::Optional(inner) => type_uses_path(inner),
        TypeExpr::Dict(k, v) => type_uses_path(k) || type_uses_path(v),
    }
}

fn write_file(path: &Path, content: &str) -> Result<(), CodegenError> {
    std::fs::write(path, content).map_err(|source| CodegenError::Io { path: path.to_path_buf(), source })
}
