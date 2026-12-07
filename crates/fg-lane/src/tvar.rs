//! `.tvar` variable/seed parser, `.tlane`/`.trun` separation checker, and scalar expression evaluators.

use crate::ast::{Expr, Item, Lit};
use crate::check::Diag;
use crate::lexer::{TokenKind, lex};
use crate::parser::{ParseError, Parser};
use crate::plan::{callee_name, find_arg};
use crate::resolve::Error;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Seed source for a root table declared in `.tlane` or `.tvar`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TableSeed {
    Inline(Vec<serde_json::Value>),
    Jsonl(PathBuf),
    Parquet(String),
    Store(String),
}

/// Parsed bindings from one or more `.tvar` files.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TvarBindings {
    pub scalars: BTreeMap<String, Expr>,
    pub tables: BTreeMap<String, TableSeed>,
}

impl TvarBindings {
    /// Merge `other` into `self` (entries in `other` override earlier ones).
    pub fn merge(&mut self, other: Self) {
        self.scalars.extend(other.scalars);
        self.tables.extend(other.tables);
    }
}

/// Parse `.tvar` source text, resolving relative seed file paths against `base_dir`.
pub fn parse_tvar(src: &str, base_dir: &Path) -> Result<TvarBindings, ParseError> {
    let tokens = lex(src)?;
    let mut p = Parser { tokens, pos: 0 };
    let mut out = TvarBindings::default();
    while !p.at(&TokenKind::Eof) {
        while p.eat(&TokenKind::Semi) {}
        if p.at(&TokenKind::Eof) {
            break;
        }
        let (name, _) = p.expect_name()?;
        p.expect(&TokenKind::Eq)?;
        let value = p.parse_expr()?;
        if let Some(seed) = classify_seed(&value, base_dir)? {
            out.tables.insert(name, seed);
        } else {
            out.scalars.insert(name, value);
        }
    }
    Ok(out)
}

/// Load and parse a `.tvar` file from disk.
pub fn load_tvar_file(path: &Path) -> Result<TvarBindings, Error> {
    let src =
        std::fs::read_to_string(path).map_err(|source| Error::Io { path: path.to_path_buf(), source })?;
    let base = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    parse_tvar(&src, base).map_err(|source| Error::Parse { path: path.to_path_buf(), source })
}

fn classify_seed(expr: &Expr, base_dir: &Path) -> Result<Option<TableSeed>, ParseError> {
    match expr {
        Expr::Call { callee, args, span }
            if matches!(callee_name(callee), Some("from_jsonl" | "from_parquet" | "from_store")) =>
        {
            let fn_name = callee_name(callee).unwrap();
            let rel = args
                .first()
                .and_then(|a| eval_str(&a.value))
                .ok_or_else(|| ParseError::at(*span, format!("{fn_name}(...) requires a string argument")))?;
            Ok(Some(match fn_name {
                "from_jsonl" => TableSeed::Jsonl(resolve_seed_path(base_dir, &rel)),
                "from_parquet" => TableSeed::Parquet(resolve_parquet_uri(base_dir, &rel)),
                "from_store" => TableSeed::Store(rel),
                _ => unreachable!(),
            }))
        }
        Expr::List(xs, _) if !xs.is_empty() && xs.iter().all(|e| matches!(e, Expr::Record(..))) => {
            Ok(Some(TableSeed::Inline(xs.iter().map(expr_to_json).collect())))
        }
        _ => Ok(None),
    }
}

fn resolve_parquet_uri(base_dir: &Path, rel: &str) -> String {
    if rel.starts_with("s3://")
        || rel.starts_with("hf://")
        || rel.starts_with("https://")
        || rel.starts_with("http://")
        || rel.starts_with("file://")
    {
        return rel.to_string();
    }
    if rel.contains('*') {
        let p = Path::new(rel);
        let full = if p.is_absolute() { p.to_path_buf() } else { base_dir.join(p) };
        return full.display().to_string();
    }
    resolve_seed_path(base_dir, rel).display().to_string()
}

fn resolve_seed_path(base_dir: &Path, rel: &str) -> PathBuf {
    let p = Path::new(rel);
    let full = if p.is_absolute() { p.to_path_buf() } else { base_dir.join(p) };
    std::fs::canonicalize(&full).unwrap_or(full)
}

/// Validate strict `.tlane` (pure topology) vs `.trun` (runtime/deploy) separation.
pub(crate) fn check_ext_items(path: &Path, items: &[Item], diags: &mut Vec<Diag>) {
    let ext = path.extension().and_then(|s| s.to_str());
    match ext {
        Some("tlane") => {
            for item in items {
                let kw = match item {
                    Item::Project { .. } => Some("project"),
                    Item::Vars { .. } => Some("vars"),
                    Item::Tune { .. } => Some("tune"),
                    Item::Storage { .. } => Some("storage"),
                    Item::Worker { .. } => Some("worker"),
                    Item::Run { .. } => Some("run"),
                    _ => None,
                };
                if let Some(kw) = kw {
                    diags.push(Diag {
                        span: item.span(),
                        message: format!("'{kw}' is only allowed in .trun files, not .tlane"),
                    });
                }
            }
        }
        Some("trun") => {
            for item in items {
                let kw = match item {
                    Item::Namespace { .. } => Some("namespace"),
                    Item::PyImport { .. } => Some("from python"),
                    Item::Let { .. } => Some("let"),
                    Item::OpDecl { .. } => Some("op"),
                    Item::ActorDecl { .. } => Some("actor"),
                    Item::Fn { .. } => Some("fn"),
                    _ => None,
                };
                if let Some(kw) = kw {
                    diags.push(Diag {
                        span: item.span(),
                        message: format!("'{kw}' is only allowed in .tlane files, not .trun"),
                    });
                }
            }
        }
        _ => {}
    }
}

fn empty_vars() -> &'static BTreeMap<String, Expr> {
    static EMPTY: std::sync::OnceLock<BTreeMap<String, Expr>> = std::sync::OnceLock::new();
    EMPTY.get_or_init(BTreeMap::new)
}

fn resolve_scalar<'a>(
    expr: &'a Expr,
    vars: &'a BTreeMap<String, Expr>,
) -> (Option<&'a Expr>, Option<String>) {
    match expr {
        Expr::Ident(n, _) if vars.contains_key(n) => resolve_scalar(&vars[n], vars),
        Expr::Call { callee, args, .. } if callee_name(callee) == Some("env") => {
            if let Some(key) = args.first().and_then(|a| eval_str_with(&a.value, vars)) {
                if let Some(v) = vars.get(&key).or_else(|| vars.get(&key.to_ascii_lowercase())) {
                    return resolve_scalar(v, vars);
                }
                if let Ok(env_val) = std::env::var(&key) {
                    return (None, Some(env_val));
                }
            }
            match find_arg(args, "default").map(|d| &d.value) {
                Some(def) => resolve_scalar(def, vars),
                None => (None, None),
            }
        }
        _ => (Some(expr), None),
    }
}

pub(crate) fn expr_to_json(expr: &Expr) -> serde_json::Value {
    expr_to_json_with(expr, empty_vars())
}

pub(crate) fn expr_to_json_with(expr: &Expr, vars: &BTreeMap<String, Expr>) -> serde_json::Value {
    let (def, env) = resolve_scalar(expr, vars);
    if let Some(v) = env {
        return serde_json::Value::String(v);
    }
    match def {
        Some(Expr::Lit(Lit::Str(s), _)) => serde_json::Value::String(s.clone()),
        Some(Expr::Lit(Lit::Int(n), _)) => serde_json::json!(n),
        Some(Expr::Lit(Lit::Float(f), _)) => serde_json::json!(f),
        Some(Expr::Lit(Lit::Bool(b), _)) => serde_json::json!(b),
        Some(Expr::Lit(Lit::DurationMs(ms), _) | Expr::Lit(Lit::SizeBytes(ms), _)) => serde_json::json!(ms),
        Some(Expr::List(xs, _) | Expr::Tuple(xs, _)) => {
            serde_json::Value::Array(xs.iter().map(|x| expr_to_json_with(x, vars)).collect())
        }
        Some(Expr::Record(xs, _)) => serde_json::Value::Object(
            xs.iter().map(|(k, v)| (k.clone(), expr_to_json_with(v, vars))).collect(),
        ),
        _ => serde_json::Value::Null,
    }
}

pub(crate) fn eval_str(expr: &Expr) -> Option<String> {
    eval_str_with(expr, empty_vars())
}

pub(crate) fn eval_str_with(expr: &Expr, vars: &BTreeMap<String, Expr>) -> Option<String> {
    let (def, env) = resolve_scalar(expr, vars);
    env.or_else(|| match def? {
        Expr::Lit(Lit::Str(s), _) => Some(s.clone()),
        _ => None,
    })
}

pub(crate) fn eval_num_with(expr: &Expr, vars: &BTreeMap<String, Expr>) -> Option<f64> {
    let (def, env) = resolve_scalar(expr, vars);
    env.and_then(|v| v.parse().ok()).or_else(|| match def? {
        Expr::Lit(Lit::Int(n), _) => Some(*n as f64),
        Expr::Lit(Lit::Float(f), _) => Some(*f),
        _ => None,
    })
}

pub(crate) fn eval_size_with(expr: &Expr, vars: &BTreeMap<String, Expr>) -> Option<String> {
    let (def, env) = resolve_scalar(expr, vars);
    env.or_else(|| match def? {
        Expr::Lit(Lit::SizeBytes(b), _) => {
            Some(if *b >= 1 << 30 { format!("{}GB", b >> 30) } else { format!("{b}B") })
        }
        Expr::Lit(Lit::Str(s), _) => Some(s.clone()),
        _ => None,
    })
}

pub(crate) fn eval_str_list_with(expr: &Expr, vars: &BTreeMap<String, Expr>) -> Vec<String> {
    match resolve_scalar(expr, vars).0 {
        Some(Expr::List(xs, _)) => xs.iter().filter_map(|x| eval_str_with(x, vars)).collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
#[path = "tests/tvar.rs"]
mod tests;
