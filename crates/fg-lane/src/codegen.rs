//! Pure-Python package generator (`fg codegen`) from `.tlane` `type` declarations.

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

/// Summary returned by [`generate_python_package`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodegenReport {
    pub package: String,
    pub out_dir: PathBuf,
    pub files: Vec<PathBuf>,
    pub type_count: usize,
}

/// Default Python package name derived from a `.tlane` file stem.
pub fn default_package_name(file: &Path) -> String {
    let raw = file.file_stem().and_then(|s| s.to_str()).unwrap_or("schema");
    let mut san: String =
        raw.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' }).collect();
    san = san.trim_matches('_').to_string();
    if san.is_empty() {
        san = "schema".into();
    }
    if san.starts_with(|c: char| c.is_ascii_digit()) {
        san.insert(0, '_');
    }
    if san.ends_with("_types") {
        san
    } else if san == "types" {
        "types_pkg".into()
    } else {
        format!("{san}_types")
    }
}

/// Walk `entry` and all transitive `import`ed `.tlane` files and generate a zero-dependency Python package.
pub fn generate_python_package(
    entry: &Path,
    out_dir: &Path,
    package: Option<&str>,
    style: CodegenStyle,
) -> Result<CodegenReport, CodegenError> {
    let resolved = load_project(entry)?;
    let decls = collect_and_sort_types(&resolved.items);
    let pkg = package.map(str::to_string).unwrap_or_else(|| default_package_name(entry));
    let pkg_dir = out_dir.join(&pkg);
    std::fs::create_dir_all(&pkg_dir).map_err(|source| CodegenError::Io { path: pkg_dir.clone(), source })?;

    let pyproject_path = out_dir.join("pyproject.toml");
    let init_path = pkg_dir.join("__init__.py");
    let types_path = pkg_dir.join("types.py");
    let py_typed_path = pkg_dir.join("py.typed");

    write_file(&pyproject_path, &render_pyproject(&pkg))?;
    write_file(&init_path, &render_init_py(&decls))?;
    write_file(&types_path, &render_types_py(&decls, style))?;
    write_file(&py_typed_path, "")?;

    Ok(CodegenReport {
        package: pkg,
        out_dir: out_dir.to_path_buf(),
        files: vec![pyproject_path, init_path, types_path, py_typed_path],
        type_count: decls.len(),
    })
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

    let mut out = String::from(
        "\"\"\"Generated by fg codegen. Do not edit manually.\"\"\"\n\nfrom __future__ import annotations\n",
    );
    let mut has_imports = false;
    if has_records && style == CodegenStyle::Dataclass {
        out.push_str("\nfrom dataclasses import dataclass\n");
        has_imports = true;
    }
    let mut typing_imports = Vec::new();
    if uses_any {
        typing_imports.push("Any");
    }
    if has_unions {
        typing_imports.push("TypeAlias");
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
            TypeBody::Record(fields) => match style {
                CodegenStyle::Dataclass => {
                    out.push_str(&format!("@dataclass\nclass {}:\n", td.name));
                    if fields.is_empty() {
                        out.push_str("    pass\n");
                    } else {
                        let (opt, req): (Vec<_>, Vec<_>) =
                            fields.iter().partition(|f| matches!(f.ty, TypeExpr::Optional(_)));
                        for f in req {
                            out.push_str(&format!("    {}: {}\n", f.name, py_type(&f.ty)));
                        }
                        for f in opt {
                            out.push_str(&format!("    {}: {} = None\n", f.name, py_type(&f.ty)));
                        }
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
                }
            },
            TypeBody::Union(variants) => {
                out.push_str(&format!("{}: TypeAlias = {}\n", td.name, variants.join(" | ")));
            }
        }
    }
    out
}

fn render_init_py(decls: &[TypeDecl]) -> String {
    let mut out = String::from("\"\"\"Generated Fieldgraph schema types.\"\"\"\n");
    if decls.is_empty() {
        out.push_str("\n__all__: list[str] = []\n");
        return out;
    }
    out.push_str("\nfrom .types import (\n");
    for d in decls {
        out.push_str(&format!("    {},\n", d.name));
    }
    out.push_str(")\n\n__all__ = [\n");
    for d in decls {
        out.push_str(&format!("    \"{}\",\n", d.name));
    }
    out.push_str("]\n");
    out
}

fn render_pyproject(pkg: &str) -> String {
    format!(
        "[build-system]\n\
         requires = [\"setuptools>=61\"]\n\
         build-backend = \"setuptools.build_meta\"\n\n\
         [project]\n\
         name = \"{pkg}\"\n\
         version = \"0.1.0\"\n\
         requires-python = \">=3.10\"\n\
         dependencies = []\n\n\
         [tool.setuptools.packages.find]\n\
         include = [\"{pkg}*\"]\n"
    )
}

fn py_type(ty: &TypeExpr) -> String {
    match ty {
        TypeExpr::Named(n) => match n.as_str() {
            "str" => "str".into(),
            "int" => "int".into(),
            "float" => "float".into(),
            "bool" => "bool".into(),
            "blob" | "bytes" => "bytes".into(),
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

fn write_file(path: &Path, content: &str) -> Result<(), CodegenError> {
    std::fs::write(path, content).map_err(|source| CodegenError::Io { path: path.to_path_buf(), source })
}
