//! Module loader and glob/`fn`/SQL expander for `.lane` v1 projects.

use crate::ast::{Expr, File, FromSource, Item, Pattern, SqlPart, TableBlock, Tier, rename_item, subst_expr};
use crate::check::Diag;
use crate::dag::build_dag;
use crate::manifest::{FgManifest, is_source_spec};
use crate::names::{BindingOrigin, collect_origins, extract_namespace};
use crate::parser::{ParseError, parse};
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

type FnDef = (Vec<String>, Vec<Item>, Option<Expr>);

fn resolve_items(
    entry: PathBuf,
    files: Vec<PathBuf>,
    raw_items: Vec<Item>,
    mut origins: Vec<(String, BindingOrigin)>,
    vars: TvarBindings,
    mut diags: Vec<Diag>,
    globs: &HashMap<String, Vec<String>>,
) -> Result<Resolved, Error> {
    let mut fns: HashMap<String, FnDef> = HashMap::new();
    let mut fn_referenced: BTreeSet<String> = BTreeSet::new();
    let mut sql_snippets: HashMap<String, Vec<SqlPart>> = HashMap::new();
    let mut expanded = Vec::new();

    for item in raw_items {
        let item = expand_globs_in_item(normalize_shorthand(item), globs);
        match item {
            Item::Fn { name, params, body, ret, .. } => {
                crate::plan::check_sql_fn_macro(&name, ret.as_ref(), &mut diags);
                crate::check::collect_used_idents(&body, &mut fn_referenced);
                if let Some(r) = &ret {
                    crate::check::collect_expr_idents(r, &mut fn_referenced);
                }
                fns.insert(name, (params, body, ret));
            }
            Item::Let { pat, tier, value, span } => {
                if let Expr::Call { callee, args, .. } = &value
                    && let Expr::Ident(fn_name, _) = callee.as_ref()
                    && let Some((params, body, ret)) = fns.get(fn_name)
                {
                    if args.len() != params.len() {
                        return Err(Error::Arity {
                            name: fn_name.clone(),
                            expected: params.len(),
                            got: args.len(),
                        });
                    }
                    let mut subst: HashMap<String, Expr> =
                        params.iter().zip(args.iter()).map(|(p, a)| (p.clone(), a.value.clone())).collect();
                    if body.is_empty() {
                        if let Some(ret_expr) = ret {
                            let val = inline_sql(subst_expr(ret_expr.clone(), &subst), &sql_snippets);
                            record_snippet(&pat, tier, &val, &mut sql_snippets);
                            expanded.push(Item::Let { pat, tier, value: val, span });
                        }
                    } else {
                        let bound = pat.bound_names();
                        let ret_names = ret.as_ref().map(expr_tuple_idents).unwrap_or_default();
                        let prefix = bound.first().copied().unwrap_or(fn_name.as_str());
                        for b_item in body {
                            if let Item::Let { pat: bpat, span: bspan, .. } = b_item {
                                for bn in bpat.bound_names() {
                                    let mapped = ret_names
                                        .iter()
                                        .position(|r| r == bn)
                                        .and_then(|i| bound.get(i).copied())
                                        .map(str::to_string)
                                        .unwrap_or_else(|| format!("{prefix}__{bn}"));
                                    subst.insert(bn.to_string(), Expr::Ident(mapped, *bspan));
                                }
                            }
                        }
                        let call_origin = origins.iter().find(|(k, _)| k == prefix).map(|(_, o)| o.clone());
                        for b_item in body {
                            let inlined =
                                inline_sql_in_item(rename_item(b_item.clone(), &subst), &sql_snippets);
                            if let Item::Let { pat: p, tier: t, value: v, .. } = &inlined {
                                record_snippet(p, *t, v, &mut sql_snippets);
                            }
                            crate::names::record_fn_origins(&inlined, call_origin.as_ref(), &mut origins);
                            expanded.push(inlined);
                        }
                    }
                } else {
                    let val = inline_sql(value, &sql_snippets);
                    record_snippet(&pat, tier, &val, &mut sql_snippets);
                    expanded.push(Item::Let { pat, tier, value: val, span });
                }
            }
            other => expanded.push(inline_sql_in_item(other, &sql_snippets)),
        }
    }

    crate::types::expand_type_bindings(&mut expanded);
    let (deps, order) = build_dag(&expanded)?;
    Ok(Resolved { entry, files, items: expanded, origins, vars, diags, deps, order, fn_referenced })
}

fn normalize_shorthand(item: Item) -> Item {
    let Item::Let { pat, tier, value, span } = item else { return item };
    let val = match value {
        Expr::Index { base, index, span: s } => {
            let src = FromSource { key: None, expr: Expr::Index { base, index, span: s }, span: s };
            Expr::TableBlock(TableBlock { sources: vec![src], ..Default::default() }, s)
        }
        Expr::List(items, s) if items.iter().any(|e| matches!(e, Expr::Spread(..))) => {
            let sources = items
                .into_iter()
                .map(|it| match it {
                    Expr::Spread(inner, sp) => FromSource { key: None, expr: *inner, span: sp },
                    other => FromSource { key: None, span: other.span(), expr: other },
                })
                .collect();
            Expr::TableBlock(TableBlock { sources, ..Default::default() }, s)
        }
        Expr::List(items, s) if tier.is_stored() => {
            Expr::TableBlock(TableBlock { inline_rows: items, ..Default::default() }, s)
        }
        other => other,
    };
    Item::Let { pat, tier, value: val, span }
}

fn record_snippet(pat: &Pattern, tier: Tier, val: &Expr, snippets: &mut HashMap<String, Vec<SqlPart>>) {
    if tier == Tier::Ephemeral
        && let (Pattern::Ident(name, _), Expr::Sql { params, parts, .. }) = (pat, val)
        && params.is_empty()
        && !is_sql_query(parts)
    {
        snippets.insert(name.clone(), parts.clone());
    }
}

fn is_sql_query(parts: &[SqlPart]) -> bool {
    parts
        .iter()
        .find_map(|p| match p {
            SqlPart::Text(t) if !t.trim().is_empty() => Some(t.trim_start()),
            _ => None,
        })
        .is_some_and(|s| {
            let head = s.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
            head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH")
        })
}

fn expr_tuple_idents(expr: &Expr) -> Vec<String> {
    match expr {
        Expr::Ident(n, _) => vec![n.clone()],
        Expr::Tuple(xs, _) => xs
            .iter()
            .filter_map(|e| match e {
                Expr::Ident(n, _) => Some(n.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn expand_globs_in_item(item: Item, globs: &HashMap<String, Vec<String>>) -> Item {
    let Item::Let { pat, tier, value: Expr::TableBlock(mut tb, tspan), span } = item else { return item };
    let mut new_sources = Vec::new();
    for src in tb.sources {
        if let Expr::Field { base, field, span: fspan } = &src.expr
            && let Expr::Field { base: alias_box, field: star, .. } = base.as_ref()
            && star == "*"
            && let Expr::Ident(alias, _) = alias_box.as_ref()
            && let Some(stems) = globs.get(alias)
        {
            for stem in stems {
                let expr = Expr::Ident(format!("{stem}.{field}"), *fspan);
                new_sources.push(FromSource { key: src.key.clone(), expr, span: src.span });
            }
        } else {
            new_sources.push(src);
        }
    }
    tb.sources = new_sources;
    Item::Let { pat, tier, value: Expr::TableBlock(tb, tspan), span }
}

fn inline_sql_in_item(item: Item, snippets: &HashMap<String, Vec<SqlPart>>) -> Item {
    match item {
        Item::Let { pat, tier, value, span } => {
            Item::Let { pat, tier, value: inline_sql(value, snippets), span }
        }
        other => other,
    }
}

fn inline_sql(expr: Expr, snippets: &HashMap<String, Vec<SqlPart>>) -> Expr {
    match expr {
        Expr::Sql { params, parts, span } => {
            let mut out = Vec::new();
            for part in parts {
                match part {
                    SqlPart::Interp(Expr::Ident(ref name, _)) if snippets.contains_key(name) => {
                        out.extend(snippets[name].clone());
                    }
                    SqlPart::Interp(Expr::Sql { params: p2, parts: sub, .. }) if p2.is_empty() => {
                        out.extend(sub);
                    }
                    other => out.push(other),
                }
            }
            Expr::Sql { params, parts: out, span }
        }
        Expr::TableBlock(mut tb, span) => {
            tb.sources.iter_mut().for_each(|s| s.expr = inline_sql(s.expr.clone(), snippets));
            tb.columns.iter_mut().for_each(|c| c.value = inline_sql(c.value.clone(), snippets));
            Expr::TableBlock(tb, span)
        }
        other => other,
    }
}

#[cfg(test)]
#[path = "tests/resolve.rs"]
mod tests;
