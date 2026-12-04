//! Module loader and glob/`fn`/SQL expander for `.lane` v1 projects.

use crate::ast::{Arg, ColDef, Expr, File, FromSource, Item, Pattern, SqlPart, TableBlock, Tier};
use crate::dag::build_dag;
use crate::parser::{ParseError, parse};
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

/// Fully resolved `.lane` project: flattened items, column-level DAG, and topological order.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    pub entry: PathBuf,
    pub files: Vec<PathBuf>,
    pub items: Vec<Item>,
    pub deps: BTreeMap<String, BTreeSet<String>>,
    pub order: Vec<String>,
}

/// Load a `.lane` entry file, resolve all module/glob imports, expand `fn` calls and SQL
/// snippets, and validate the column-level DAG.
pub fn load_project(entry: &Path) -> Result<Resolved, Error> {
    let mut loader = Loader::default();
    let canon = canonical(entry)?;
    let items = loader.load_file(&canon, None)?;
    resolve_items(canon, loader.files, items, &loader.globs)
}

/// Resolve an already-parsed single `.lane` file (no filesystem imports).
pub fn resolve_file(file: File) -> Result<Resolved, Error> {
    resolve_items(PathBuf::new(), Vec::new(), file.items, &HashMap::new())
}

#[derive(Default)]
struct Loader {
    files: Vec<PathBuf>,
    loaded: HashSet<PathBuf>,
    visiting: Vec<PathBuf>,
    globs: HashMap<String, Vec<String>>,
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

        let src =
            std::fs::read_to_string(path).map_err(|source| Error::Io { path: path.to_path_buf(), source })?;
        let parsed = parse(&src).map_err(|source| Error::Parse { path: path.to_path_buf(), source })?;

        let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
        let (mut out, mut local_items) = (Vec::new(), Vec::new());
        for item in parsed.items {
            if let Item::ModImport { path: rel, glob, alias, .. } = item {
                if glob {
                    let dir = base_dir.join(&rel);
                    let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
                        .map_err(|source| Error::Io { path: dir.clone(), source })?
                        .filter_map(|e| e.ok().map(|e| e.path()))
                        .filter(|p| matches!(p.extension().and_then(|s| s.to_str()), Some("tlane" | "lane")))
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
                        let canon = canonical(&ep)?;
                        out.extend(self.load_file(&canon, Some(&mod_prefix))?);
                    }
                    self.globs.insert(alias_name, stems);
                } else {
                    let target = resolve_mod_path(base_dir, &rel)?;
                    let canon = canonical(&target)?;
                    out.extend(self.load_file(&canon, alias.as_deref())?);
                }
            } else if let Item::PyImport { mut source, items, span } = item {
                if source.starts_with('.') {
                    let joined = base_dir.join(&source);
                    if let Ok(canon) = std::fs::canonicalize(&joined) {
                        source = canon.display().to_string();
                    }
                }
                local_items.push(Item::PyImport { source, items, span });
            } else {
                local_items.push(item);
            }
        }
        self.visiting.pop();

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

fn resolve_mod_path(base: &Path, rel: &str) -> Result<PathBuf, Error> {
    for p in [base.join(rel), base.join(format!("{rel}.tlane")), base.join(format!("{rel}.lane"))] {
        if p.is_file() {
            return Ok(p);
        }
    }
    Err(Error::Io {
        path: base.join(format!("{rel}.tlane")),
        source: std::io::Error::new(std::io::ErrorKind::NotFound, "module file not found"),
    })
}

fn collect_top_renames(items: &[Item], pfx: &str) -> HashMap<String, Expr> {
    let mut map = HashMap::new();
    for item in items {
        if let Item::Let { pat, span, .. } = item {
            for name in pat.bound_names() {
                map.insert(name.to_string(), Expr::Ident(format!("{pfx}.{name}"), *span));
            }
        }
    }
    map
}

type FnDef = (Vec<String>, Vec<Item>, Option<Expr>);

fn resolve_items(
    entry: PathBuf,
    files: Vec<PathBuf>,
    raw_items: Vec<Item>,
    globs: &HashMap<String, Vec<String>>,
) -> Result<Resolved, Error> {
    let mut fns: HashMap<String, FnDef> = HashMap::new();
    let mut sql_snippets: HashMap<String, Vec<SqlPart>> = HashMap::new();
    let mut expanded = Vec::new();

    for item in raw_items {
        let item = expand_globs_in_item(item, globs);
        match item {
            Item::Fn { name, params, body, ret, .. } => {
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
                        for b_item in body {
                            let inlined =
                                inline_sql_in_item(rename_item(b_item.clone(), &subst), &sql_snippets);
                            if let Item::Let { pat: p, tier: t, value: v, .. } = &inlined {
                                record_snippet(p, *t, v, &mut sql_snippets);
                            }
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

    let (deps, order) = build_dag(&expanded)?;
    Ok(Resolved { entry, files, items: expanded, deps, order })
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
        Expr::Tuple(xs, _) => {
            xs.iter().filter_map(|e| if let Expr::Ident(n, _) = e { Some(n.clone()) } else { None }).collect()
        }
        _ => Vec::new(),
    }
}

fn expand_globs_in_item(item: Item, globs: &HashMap<String, Vec<String>>) -> Item {
    let Item::Let { pat, tier, value: Expr::TableBlock(mut tb, tspan), span } = item else {
        return item;
    };
    let mut new_sources = Vec::new();
    for src in tb.sources {
        if let Expr::Field { base, field, span: fspan } = &src.expr
            && let Expr::Field { base: alias_box, field: star, .. } = base.as_ref()
            && star == "*"
            && let Expr::Ident(alias, _) = alias_box.as_ref()
            && let Some(stems) = globs.get(alias)
        {
            for stem in stems {
                new_sources.push(FromSource {
                    key: src.key.clone(),
                    expr: Expr::Ident(format!("{stem}.{field}"), *fspan),
                    span: src.span,
                });
            }
        } else {
            new_sources.push(src);
        }
    }
    tb.sources = new_sources;
    Item::Let { pat, tier, value: Expr::TableBlock(tb, tspan), span }
}

fn rename_item(item: Item, subst: &HashMap<String, Expr>) -> Item {
    match item {
        Item::Let { pat, tier, value, span } => {
            Item::Let { pat: rename_pat(pat, subst), tier, value: subst_expr(value, subst), span }
        }
        other => other,
    }
}

fn rename_pat(pat: Pattern, subst: &HashMap<String, Expr>) -> Pattern {
    let ren = |n: String| match subst.get(&n) {
        Some(Expr::Ident(nn, _)) => nn.clone(),
        _ => n,
    };
    match pat {
        Pattern::Ident(n, s) => Pattern::Ident(ren(n), s),
        Pattern::Typed { name, ty, span } => Pattern::Typed { name: ren(name), ty, span },
        Pattern::Tuple(ps, s) => Pattern::Tuple(ps.into_iter().map(|p| rename_pat(p, subst)).collect(), s),
    }
}

fn subst_expr(expr: Expr, s: &HashMap<String, Expr>) -> Expr {
    let f = |e: Expr| subst_expr(e, s);
    let fa = |args: Vec<Arg>| {
        args.into_iter().map(|a| Arg { name: a.name, value: f(a.value), span: a.span }).collect()
    };
    match expr {
        Expr::Ident(ref n, _) if s.contains_key(n) => s[n].clone(),
        Expr::Field { base, field, span } => Expr::Field { base: Box::new(f(*base)), field, span },
        Expr::Index { base, index, span } => {
            Expr::Index { base: Box::new(f(*base)), index: Box::new(f(*index)), span }
        }
        Expr::VersionAt { base, tag, span } => Expr::VersionAt { base: Box::new(f(*base)), tag, span },
        Expr::Call { callee, args, span } => {
            Expr::Call { callee: Box::new(f(*callee)), args: fa(args), span }
        }
        Expr::Stream { target, args, span } => {
            Expr::Stream { target: Box::new(f(*target)), args: fa(args), span }
        }
        Expr::Actor { callee, args, span } => {
            Expr::Actor { callee: Box::new(f(*callee)), args: fa(args), span }
        }
        Expr::Sql { params, parts, span } => Expr::Sql {
            params: fa(params),
            parts: parts
                .into_iter()
                .map(|p| match p {
                    SqlPart::Text(t) => SqlPart::Text(t),
                    SqlPart::Interp(e) => SqlPart::Interp(f(e)),
                })
                .collect(),
            span,
        },
        Expr::TableBlock(tb, span) => Expr::TableBlock(
            TableBlock {
                sources: tb
                    .sources
                    .into_iter()
                    .map(|src| FromSource { key: src.key.map(f), expr: f(src.expr), span: src.span })
                    .collect(),
                fields: tb.fields,
                columns: tb
                    .columns
                    .into_iter()
                    .map(|c| ColDef { pat: c.pat, tier: c.tier, value: f(c.value), span: c.span })
                    .collect(),
            },
            span,
        ),
        Expr::List(xs, sp) => Expr::List(xs.into_iter().map(f).collect(), sp),
        Expr::Tuple(xs, sp) => Expr::Tuple(xs.into_iter().map(f).collect(), sp),
        Expr::Record(xs, sp) => Expr::Record(xs.into_iter().map(|(k, v)| (k, f(v))).collect(), sp),
        Expr::BinOp { op, lhs, rhs, span } => {
            Expr::BinOp { op, lhs: Box::new(f(*lhs)), rhs: Box::new(f(*rhs)), span }
        }
        other => other,
    }
}

fn inline_sql_in_item(item: Item, snippets: &HashMap<String, Vec<SqlPart>>) -> Item {
    if let Item::Let { pat, tier, value, span } = item {
        return Item::Let { pat, tier, value: inline_sql(value, snippets), span };
    }
    item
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
