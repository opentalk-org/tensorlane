//! Pure-Rust Python AST/signature inspector and `github:` repository resolver.

use crate::dag::{find_top, is_ident, split_top, strip_py_line};
use crate::manifest::{FgManifest, is_source_spec};
pub use crate::pyast_deps::op_key_for_path;
pub use crate::pyast_parse::parse_python;
use fg_logic::keys;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PyAstError {
    #[error("python source not found: {0}")]
    NotFound(String),
    #[error("I/O error reading {path}: {source}")]
    Io { path: PathBuf, source: std::io::Error },
    #[error("invalid github spec '{0}': expected github:org/repo@ref")]
    BadGithubSpec(String),
    #[error("git fetch failed for '{url}': {detail}")]
    Git { url: String, detail: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PyParam {
    pub name: String,
    pub annotation: Option<String>,
    pub has_default: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PyFunc {
    pub name: String,
    pub is_async: bool,
    pub is_generator: bool,
    pub params: Vec<PyParam>,
    pub return_type: Option<String>,
    pub doc: Option<String>,
    pub source: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PyField {
    pub name: String,
    pub annotation: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PyRecordKind {
    Class,
    Dataclass,
    TypedDict,
    NamedTuple,
    Protocol,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PyClass {
    pub name: String,
    pub kind: PyRecordKind,
    pub is_total_false: bool,
    pub doc: Option<String>,
    pub fields: Vec<PyField>,
    pub init: Option<PyFunc>,
    pub call: Option<PyFunc>,
    pub source: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PySymbol {
    Func(PyFunc),
    Class(Box<PyClass>),
}

impl PySymbol {
    pub fn as_callable(&self) -> Option<&PyFunc> {
        match self {
            Self::Func(f) => Some(f),
            Self::Class(c) => c.call.as_ref(),
        }
    }
    pub fn is_generator(&self) -> bool {
        self.as_callable().is_some_and(|f| f.is_generator)
    }
    pub fn return_type(&self) -> Option<&str> {
        self.as_callable().and_then(|f| f.return_type.as_deref())
    }
    pub fn params(&self) -> &[PyParam] {
        self.as_callable().map_or(&[], |f| f.params.as_slice())
    }
    pub fn init_params(&self) -> &[PyParam] {
        match self {
            Self::Class(c) => c.init.as_ref().map_or(&[], |f| f.params.as_slice()),
            Self::Func(f) => f.params.as_slice(),
        }
    }
    pub fn is_record(&self) -> bool {
        matches!(self, Self::Class(c) if c.kind != PyRecordKind::Class)
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PyModule {
    pub symbols: BTreeMap<String, PySymbol>,
    pub globals: BTreeMap<String, String>,
    pub locations: BTreeMap<String, (PathBuf, u32, u32)>,
}
fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> PyAstError + '_ {
    move |source| PyAstError::Io { path: path.to_path_buf(), source }
}

/// Resolve a `from python("...")` spec against `base_dir` (named source, `git:`/`github:`, or local file/dir).
pub fn resolve_py_source(spec: &str, base_dir: &Path) -> Result<PathBuf, PyAstError> {
    if spec.split(['/', '\\']).any(|seg| seg == "..") {
        return Err(PyAstError::NotFound(format!(
            "'{spec}' uses '../' — declare a named source in fg.toml (e.g. 'name:path.py')"
        )));
    }
    let base = if is_source_spec(spec) {
        FgManifest::load(base_dir).resolve_source_path(spec, base_dir).map_err(|msg| {
            if msg.contains("invalid github spec") {
                PyAstError::BadGithubSpec(spec.into())
            } else if spec.starts_with("git:") || spec.starts_with("github:") || msg.contains("git ") {
                PyAstError::Git { url: spec.into(), detail: msg }
            } else {
                PyAstError::NotFound(msg)
            }
        })?
    } else {
        base_dir.join(spec)
    };
    if base.is_dir() {
        return Ok(if base.join("__init__.py").is_file() { base.join("__init__.py") } else { base });
    }
    let py = PathBuf::from(format!("{}.py", base.display()));
    let pyi = PathBuf::from(format!("{}.pyi", base.display()));
    [base, py, pyi].into_iter().find(|p| p.is_file()).ok_or_else(|| PyAstError::NotFound(spec.into()))
}

/// Read and inspect a `.py`/`.pyi` file or directory of Python modules.
pub fn inspect_file(path: &Path) -> Result<PyModule, PyAstError> {
    if path.is_file()
        && let Some(m) = crate::pyast_deps::inspect_cached(path)
    {
        return Ok(m);
    }
    let mut files: Vec<PathBuf> = if path.is_dir() {
        let ok = |p: &PathBuf| matches!(p.extension().and_then(|s| s.to_str()), Some("py" | "pyi"));
        std::fs::read_dir(path)
            .map_err(io_err(path))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(ok)
            .collect()
    } else {
        vec![path.to_path_buf()]
    };
    files.sort();
    let mut out = PyModule::default();
    for fp in files {
        let sub = match crate::pyast_deps::inspect_cached(&fp) {
            Some(m) => m,
            None => {
                let mut m = parse_python(&std::fs::read_to_string(&fp).map_err(io_err(&fp))?);
                m.locations.values_mut().for_each(|(p, _, _)| *p = fp.clone());
                m
            }
        };
        out.symbols.extend(sub.symbols);
        out.globals.extend(sub.globals);
        out.locations.extend(sub.locations);
    }
    Ok(out)
}

/// Deterministic `fg_model::ids::Key` from normalized source + reached top-level helpers/globals.
pub fn op_key(module: &PyModule, symbol_name: &str) -> Option<Key> {
    let root = module.symbols.get(symbol_name)?;
    let (mut seen, mut q) =
        (BTreeSet::from([symbol_name.to_string()]), VecDeque::from([symbol_name.to_string()]));
    let src_of = |n: &str| match module.symbols.get(n) {
        Some(PySymbol::Func(f)) => f.source.as_str(),
        Some(PySymbol::Class(c)) => c.source.as_str(),
        None => module.globals.get(n).map_or("", String::as_str),
    };
    while let Some(name) = q.pop_front() {
        for id in
            src_of(&name).split(|c: char| !c.is_ascii_alphanumeric() && c != '_').filter(|s| is_ident(s))
        {
            if (module.symbols.contains_key(id) || module.globals.contains_key(id)) && seen.insert(id.into())
            {
                q.push_back(id.into());
            }
        }
    }
    let mut h = blake3::Hasher::new();
    for name in &seen {
        for l in src_of(name).lines().map(|l| strip_py_line(l, false)).filter(|l| !l.trim().is_empty()) {
            h.update(l.trim_end().as_bytes()).update(b"\n");
        }
        h.update(b"\0");
    }
    let shape = match root {
        PySymbol::Func(f) => format!("fn:{}:{}", f.is_async, f.is_generator),
        PySymbol::Class(c) => format!("cls:{:?}:{}", c.kind, root.is_generator()),
    };
    Some(keys::op_key(h.finalize().as_bytes(), b"", shape.as_bytes()))
}

pub(crate) fn apply_inheritance(m: &mut PyModule, class_bases: &[(String, Vec<String>)]) {
    for (name, bases) in class_bases {
        let parents: Vec<PyClass> = bases
            .iter()
            .filter(|b| *b != name)
            .filter_map(|b| match m.symbols.get(b) {
                Some(PySymbol::Class(c)) => Some((**c).clone()),
                _ => None,
            })
            .collect();
        let Some(PySymbol::Class(child)) = m.symbols.get_mut(name) else { continue };
        for parent in parents {
            if child.call.is_none() {
                child.call = parent.call;
            }
            if child.init.is_none() {
                child.init = parent.init;
            }
            if child.kind == PyRecordKind::Class && parent.kind != PyRecordKind::Class {
                child.kind = parent.kind;
            }
            if (child.kind != PyRecordKind::Class || parent.kind != PyRecordKind::Class)
                && !parent.fields.is_empty()
            {
                let existing: BTreeSet<String> = child.fields.iter().map(|f| f.name.clone()).collect();
                let mut merged: Vec<PyField> =
                    parent.fields.into_iter().filter(|f| !existing.contains(&f.name)).collect();
                merged.extend(std::mem::take(&mut child.fields));
                child.fields = merged;
            }
        }
    }
}

pub(crate) fn record_global(
    stmt: &str,
    globals: &mut BTreeMap<String, String>,
    aliases: &mut BTreeMap<String, String>,
) {
    let joined: String = stmt
        .lines()
        .map(|l| strip_py_line(l, false))
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let Some((lhs, rhs)) = joined.split_once('=') else { return };
    if rhs.starts_with('=') {
        return;
    }
    let (lhs, rhs) = (lhs.trim(), rhs.trim());
    if let Some(rest) = lhs.strip_prefix("type ") {
        let name = rest.trim();
        if is_ident(name) {
            globals.insert(name.into(), stmt.into());
            if !rhs.is_empty() {
                aliases.insert(name.into(), rhs.into());
            }
        }
        return;
    }
    let (name, ann) = lhs.split_once(':').map_or((lhs, None), |(n, a)| (n.trim(), Some(a.trim())));
    if !is_ident(name) {
        return;
    }
    globals.insert(name.into(), stmt.into());
    let explicit_alias = ann.is_some_and(|a| a == "TypeAlias" || a.ends_with(".TypeAlias"));
    if !rhs.is_empty() && (explicit_alias || (ann.is_none() && is_type_expr(rhs))) {
        aliases.insert(name.into(), rhs.into());
    }
}

fn is_type_expr(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() || t.starts_with('[') || matches!(t, "None" | "True" | "False" | "...") {
        return false;
    }
    split_top(t, '|').into_iter().all(is_type_atom)
}

fn is_type_expr_or_none(s: &str) -> bool {
    let t = s.trim();
    !t.is_empty() && split_top(t, '|').into_iter().all(is_type_atom)
}

fn is_type_atom(s: &str) -> bool {
    let t = s.trim();
    if t == "None" || t == "..." {
        return true;
    }
    if t.is_empty() || matches!(t, "True" | "False") {
        return false;
    }
    if let Some(inner) = t.strip_prefix('[').and_then(|r| r.strip_suffix(']')) {
        return split_top(inner, ',').into_iter().filter(|p| !p.trim().is_empty()).all(is_type_expr_or_none);
    }
    let (head, args) = match find_top(t, '[', 0) {
        Some(k) if t.ends_with(']') => (&t[..k], Some(&t[k + 1..t.len() - 1])),
        Some(_) => return false,
        None => (t, None),
    };
    let head = head.trim();
    if head.is_empty() || !head.split('.').all(is_ident) {
        return false;
    }
    args.is_none_or(|a| {
        split_top(a, ',').into_iter().filter(|p| !p.trim().is_empty()).all(is_type_expr_or_none)
    })
}

fn expand_alias(ann: &str, aliases: &BTreeMap<String, String>, seen: &mut BTreeSet<String>) -> String {
    let (b, mut out, mut i) = (ann.as_bytes(), String::with_capacity(ann.len()), 0);
    while i < b.len() {
        if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            let id = &ann[s..i];
            let dotted = s > 0 && b[s - 1] == b'.';
            if !dotted
                && let Some(target) = aliases.get(id)
                && seen.insert(id.into())
            {
                out.push_str(&expand_alias(target, aliases, seen));
                seen.remove(id);
            } else {
                out.push_str(id);
            }
        } else {
            let ch = ann[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

pub(crate) fn apply_aliases(m: &mut PyModule, aliases: &BTreeMap<String, String>) {
    let expand_fn = |f: &mut PyFunc| {
        for p in &mut f.params {
            if let Some(ann) = &mut p.annotation {
                *ann = expand_alias(ann, aliases, &mut BTreeSet::new());
            }
        }
        if let Some(ret) = &mut f.return_type {
            *ret = expand_alias(ret, aliases, &mut BTreeSet::new());
        }
    };
    for sym in m.symbols.values_mut() {
        match sym {
            PySymbol::Func(f) => expand_fn(f),
            PySymbol::Class(c) => {
                for f in &mut c.fields {
                    f.annotation = expand_alias(&f.annotation, aliases, &mut BTreeSet::new());
                }
                if let Some(f) = &mut c.init {
                    expand_fn(f);
                }
                if let Some(f) = &mut c.call {
                    expand_fn(f);
                }
            }
        }
    }
}

pub(crate) fn parse_pep723_block(raw: &str) -> Vec<String> {
    let mut lines = raw.lines();
    if !lines.any(|l| l.trim_end() == "# /// script") {
        return Vec::new();
    }
    lines
        .take_while(|l| l.trim_end() != "# ///")
        .map(|l| {
            crate::dag::strip_py_line(
                l.strip_prefix("# ").or_else(|| l.strip_prefix('#')).unwrap_or(""),
                false,
            )
        })
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

pub(crate) fn norm_path(path: &std::path::Path) -> std::path::PathBuf {
    let mut out = std::path::PathBuf::new();
    for c in path.components() {
        match c {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir if out.pop() => {}
            other => out.push(other),
        }
    }
    out
}
