//! Module loader and glob/`fn`/SQL expander for `.lane` v1 projects.

use crate::ast::{Expr, File, Item, rename_item};
use crate::check::Diag;
use crate::manifest::{FgManifest, is_source_spec};
use crate::names::{BindingOrigin, collect_origins, extract_namespace};
use crate::parser::{ParseError, parse};
use crate::resolve_expand::resolve_items;
use crate::tvar::{TvarBindings, check_ext_items, load_tvar_file};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Resolution error across module loading, expansion, and DAG validation.
#[derive(Debug, Error)]
pub enum Error {
    #[error("I/O error reading {path}: {source}")]
    Io { path: PathBuf, source: std::io::Error },
    #[error("parse error in {path}: {source}")]
    Parse { path: PathBuf, source: ParseError },
    #[error("circular module import: {}", .0.join(" -> "))]
    ImportCycle(Vec<String>),
    #[error("function '{name}' expects {expected} arguments, got {got}")]
    Arity { name: String, expected: usize, got: usize },
    #[error("cyclic dependency outside loop: {}", .0.join(" -> "))]
    Cycle(Vec<String>),
}

/// Fully resolved `.tlane`/`.trun` project: flattened items, `.tvar` bindings, column-level DAG, and order.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    pub entry: PathBuf,
    pub files: Vec<PathBuf>,
    pub items: Vec<Item>,
    pub origins: Vec<(String, BindingOrigin)>,
    pub vars: TvarBindings,
    pub diags: Vec<Diag>,
    pub deps: BTreeMap<String, BTreeSet<String>>,
    pub order: Vec<String>,
    pub fn_referenced: BTreeSet<String>,
}

/// Load a `.tlane`/`.trun`/`.lane` entry file, resolve all imports & `.tvar` files, expand `fn`/SQL,
/// and validate the column-level DAG.
pub fn load_project(entry: &Path) -> Result<Resolved, Error> {
    load_project_with_overrides(entry, &HashMap::new())
}

/// Like [`load_project`], but substitutes in-memory buffer text for any file present in `overrides`
/// (used by `fg lsp` so live editor checks run the exact same pipeline as `fg check`).
pub fn load_project_with_overrides(
    entry: &Path,
    overrides: &HashMap<PathBuf, String>,
) -> Result<Resolved, Error> {
    let mut loader = Loader { overrides: overrides.clone(), ..Default::default() };
    let canon = canonical(entry)?;
    let items = loader.load_file(&canon, None)?;
    resolve_items(canon, loader.files, items, loader.origins, loader.vars, loader.diags, &loader.globs)
}

/// Resolve an already-parsed single `.tlane`/`.lane` file (no filesystem imports).
pub fn resolve_file(file: File) -> Result<Resolved, Error> {
    let (mut diags, mut origins) = (Vec::new(), Vec::new());
    let ns = extract_namespace(Path::new(""), &file.items, &mut diags);
    collect_origins(&file.items, None, &ns, Path::new(""), &mut origins);
    resolve_items(
        PathBuf::new(),
        Vec::new(),
        file.items,
        origins,
        TvarBindings::default(),
        diags,
        &HashMap::new(),
    )
}

#[derive(Default)]
struct Loader {
    overrides: HashMap<PathBuf, String>,
    files: Vec<PathBuf>,
    loaded: HashSet<PathBuf>,
    visiting: Vec<PathBuf>,
    globs: HashMap<String, Vec<String>>,
    origins: Vec<(String, BindingOrigin)>,
    vars: TvarBindings,
    diags: Vec<Diag>,
}

impl Loader {
    fn load_file(&mut self, path: &Path, prefix: Option<&str>) -> Result<Vec<Item>, Error> {
        if let Some(idx) = self.visiting.iter().position(|p| p == path) {
            let mut cycle: Vec<String> =
                self.visiting[idx..].iter().map(|p| p.display().to_string()).collect();
            cycle.push(path.display().to_string());
            return Err(Error::ImportCycle(cycle));
        }
        if !self.loaded.insert(path.to_path_buf()) {
            return Ok(Vec::new());
        }
        self.visiting.push(path.to_path_buf());
        self.files.push(path.to_path_buf());

        let src = match self.overrides.get(path) {
            Some(s) => s.clone(),
            None => std::fs::read_to_string(path)
                .map_err(|source| Error::Io { path: path.to_path_buf(), source })?,
        };
        let parsed = parse(&src).map_err(|source| Error::Parse { path: path.to_path_buf(), source })?;
        check_ext_items(path, &parsed.items, &mut self.diags);
        let ns = extract_namespace(path, &parsed.items, &mut self.diags);
        let is_tlane = path.extension().and_then(|s| s.to_str()) == Some("tlane");

        let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
        let (mut out, mut local_items) = (Vec::new(), Vec::new());
        for item in parsed.items {
            match item {
                Item::Vars { path: rel, .. } => {
                    if !is_tlane {
                        let target = resolve_mod_path(base_dir, &rel)?;
                        let canon = canonical(&target)?;
                        self.files.push(canon.clone());
                        self.vars.merge(load_tvar_file(&canon)?);
                    }
                }
                Item::ModImport { path: rel, glob, alias, .. } => {
                    if glob {
                        let dir = resolve_source_or_join(base_dir, &rel)?;
                        let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
                            .map_err(|source| Error::Io { path: dir.clone(), source })?
                            .filter_map(|e| e.ok().map(|e| e.path()))
                            .filter(|p| {
                                matches!(p.extension().and_then(|s| s.to_str()), Some("tlane" | "lane"))
                            })
                            .collect();
                        entries.sort();
                        let alias_name = alias.unwrap_or_else(|| {
                            dir.file_name().and_then(|s| s.to_str()).unwrap_or("mod").to_string()
                        });
                        let mut stems = Vec::new();
                        for ep in entries {
                            let stem = ep.file_stem().and_then(|s| s.to_str()).unwrap_or("item");
                            let mod_prefix = format!("{alias_name}.{stem}");
                            stems.push(mod_prefix.clone());
                            out.extend(self.load_file(&canonical(&ep)?, Some(&mod_prefix))?);
                        }
                        self.globs.insert(alias_name, stems);
                    } else {
                        let canon = canonical(&resolve_mod_path(base_dir, &rel)?)?;
                        out.extend(self.load_file(&canon, alias.as_deref())?);
                    }
                }
                Item::PyImport { mut source, items, span } => {
                    if source.starts_with('.') {
                        let joined = base_dir.join(&source);
                        if let Ok(canon) = std::fs::canonicalize(&joined) {
                            source = canon.display().to_string();
                        }
                    }
                    local_items.push(Item::PyImport { source, items, span });
                }
                other => local_items.push(other),
            }
        }
        self.visiting.pop();
        collect_origins(&local_items, prefix, &ns, path, &mut self.origins);

        if let Some(pfx) = prefix {
            let renames = collect_top_renames(&local_items, pfx);
            out.extend(local_items.into_iter().map(|it| rename_item(it, &renames)));
        } else {
            out.extend(local_items);
        }
        Ok(out)
    }
}

fn canonical(path: &Path) -> Result<PathBuf, Error> {
    std::fs::canonicalize(path).map_err(|source| Error::Io { path: path.to_path_buf(), source })
}

fn resolve_source_or_join(base: &Path, rel: &str) -> Result<PathBuf, Error> {
    if is_source_spec(rel) {
        FgManifest::load(base).resolve_source_path(rel, base).map_err(|msg| Error::Io {
            path: PathBuf::from(rel),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, msg),
        })
    } else {
        Ok(base.join(rel))
    }
}

fn resolve_mod_path(base: &Path, rel: &str) -> Result<PathBuf, Error> {
    let stem = resolve_source_or_join(base, rel)?;
    if stem.is_file() {
        return Ok(stem);
    }
    let raw = stem.display().to_string();
    for ext in ["tlane", "trun", "tvar", "lane"] {
        let p = PathBuf::from(format!("{raw}.{ext}"));
        if p.is_file() {
            return Ok(p);
        }
    }
    Err(Error::Io {
        path: PathBuf::from(format!("{raw}.tlane")),
        source: std::io::Error::new(std::io::ErrorKind::NotFound, "module file not found"),
    })
}

fn collect_top_renames(items: &[Item], pfx: &str) -> HashMap<String, Expr> {
    let mut map = HashMap::new();
    for item in items {
        match item {
            Item::Let { pat, span, .. } => {
                for name in pat.bound_names() {
                    map.insert(name.to_string(), Expr::Ident(format!("{pfx}.{name}"), *span));
                }
            }
            Item::OpDecl { name, span, .. } | Item::ActorDecl { name, span, .. } => {
                map.insert(name.clone(), Expr::Ident(format!("{pfx}.{name}"), *span));
            }
            _ => {}
        }
    }
    map
}

#[cfg(test)]
#[path = "tests/resolve.rs"]
mod tests;
