//! Pure-Rust Python AST/signature inspector and `github:` repository resolver.

use crate::dag::{brace_delta, find_top, is_ident, split_top, strip_py_line};
use fg_logic::keys;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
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
}
fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> PyAstError + '_ {
    move |source| PyAstError::Io { path: path.to_path_buf(), source }
}

/// Resolve a `from python("...")` spec against `base_dir` (local file/dir or `github:org/repo@ref`).
pub fn resolve_py_source(spec: &str, base_dir: &Path) -> Result<PathBuf, PyAstError> {
    if let Some(rest) = spec.strip_prefix("github:") {
        let bad = || PyAstError::BadGithubSpec(spec.into());
        let (rp, rs) = rest.split_once('@').ok_or_else(bad)?;
        let (org, repo) = rp.split_once('/').ok_or_else(bad)?;
        if org.is_empty() || repo.is_empty() || repo.contains('/') || rs.is_empty() {
            return Err(bad());
        }
        let (rev, sub) = rs.split_once('/').map_or((rs, None), |(r, s)| (r, Some(s)));
        let hash = blake3::hash(format!("{org}/{repo}@{rev}").as_bytes()).to_hex();
        let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let dest = home.join(".fieldgraph/repos").join(&hash[..16]);
        if !dest.exists() {
            std::fs::create_dir_all(dest.parent().unwrap()).map_err(io_err(dest.parent().unwrap()))?;
            let url = format!("https://github.com/{org}/{repo}.git");
            let args = ["clone", "--depth", "1", "--branch", rev, &url];
            let out = Command::new("git").args(args).arg(&dest).output().map_err(io_err(&dest))?;
            if !out.status.success() {
                return Err(PyAstError::Git {
                    url,
                    detail: String::from_utf8_lossy(&out.stderr).trim().into(),
                });
            }
        }
        return Ok(sub.map_or(dest.clone(), |s| dest.join(s)));
    }
    let d = base_dir.join(spec);
    if d.is_dir() {
        return Ok(if d.join("__init__.py").is_file() { d.join("__init__.py") } else { d });
    }
    [d, base_dir.join(format!("{spec}.py")), base_dir.join(format!("{spec}.pyi"))]
        .into_iter()
        .find(|p| p.is_file())
        .ok_or_else(|| PyAstError::NotFound(spec.into()))
}

/// Read and inspect a `.py`/`.pyi` file or directory of Python modules.
pub fn inspect_file(path: &Path) -> Result<PyModule, PyAstError> {
    let mut files = if path.is_dir() {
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
        let sub = parse_python(&std::fs::read_to_string(&fp).map_err(io_err(&fp))?);
        out.symbols.extend(sub.symbols);
        out.globals.extend(sub.globals);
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

/// Parse Python source text into top-level functions, classes, and module globals.
pub fn parse_python(src: &str) -> PyModule {
    let lines: Vec<&str> = src.lines().collect();
    let (mut m, mut decs, mut i) = (PyModule::default(), Vec::new(), 0);
    while i < lines.len() {
        let (t, ind) = (lines[i].trim(), indent_of(lines[i]));
        if t.is_empty() || t.starts_with('#') || ind > 0 {
            if ind > 0 {
                decs.clear();
            }
            i += 1;
        } else if t.starts_with('@') {
            decs.push(t);
            i += 1;
        } else {
            let d = std::mem::take(&mut decs);
            if t.starts_with("def ") || t.starts_with("async def ") {
                let (f, next) = parse_func(&lines, i, 0, &d);
                if let Some(f) = f {
                    m.symbols.insert(f.name.clone(), PySymbol::Func(f));
                }
                i = next;
            } else if t.starts_with("class ") {
                let (c, next) = parse_class(&lines, i, &d);
                if let Some(c) = c {
                    m.symbols.insert(c.name.clone(), PySymbol::Class(Box::new(c)));
                }
                i = next;
            } else {
                let (next, stmt) = collect_balanced(&lines, i, false);
                if let Some(lhs) = stmt.lines().next().and_then(|l| l.trim().split_once('=')).map(|x| x.0) {
                    let name = lhs.split_once(':').map_or(lhs, |x| x.0).trim();
                    if is_ident(name) {
                        m.globals.insert(name.into(), stmt);
                    }
                }
                i = next;
            }
        }
    }
    m
}

fn parse_func(lines: &[&str], start: usize, base: usize, decs: &[&str]) -> (Option<PyFunc>, usize) {
    let (hdr_end, header) = collect_balanced(lines, start, true);
    let body_end = block_end(lines, hdr_end, base);
    let h = header.trim();
    let (is_async, rest) =
        h.strip_prefix("async def ").map_or((false, h.strip_prefix("def ").unwrap_or("")), |r| (true, r));
    let Some((name, after)) = rest.split_once('(') else { return (None, body_end.max(start + 1)) };
    let Some(close) = find_top(after, ')', 1) else { return (None, body_end.max(start + 1)) };
    let ret =
        after[close + 1..].trim().strip_prefix("->").map(|s| s.trim_end_matches(':').trim().to_string());
    let body = &lines[hdr_end..body_end];
    let params = split_top(&after[..close], ',')
        .into_iter()
        .filter_map(|raw| {
            let p = raw.trim();
            if p.is_empty() || matches!(p, "/" | "*") {
                return None;
            }
            let (lhs, has_default) = find_top(p, '=', 0).map_or((p, false), |k| (p[..k].trim(), true));
            let (n, ann) = find_top(lhs, ':', 0)
                .map_or((lhs, None), |k| (lhs[..k].trim(), Some(lhs[k + 1..].trim().into())));
            (n != "self" && n != "cls").then(|| PyParam { name: n.into(), annotation: ann, has_default })
        })
        .collect();
    let source = decs.iter().chain(&lines[start..body_end]).copied().collect::<Vec<_>>().join("\n");
    let f = PyFunc {
        name: name.trim().into(),
        is_async,
        is_generator: has_yield(body, base),
        params,
        return_type: ret.filter(|s| !s.is_empty()),
        doc: docstring(body),
        source,
    };
    (Some(f), body_end)
}

fn parse_class(lines: &[&str], start: usize, decs: &[&str]) -> (Option<PyClass>, usize) {
    let (hdr_end, header) = collect_balanced(lines, start, true);
    let body_end = block_end(lines, hdr_end, 0);
    let rest = header.trim().strip_prefix("class ").unwrap_or("").trim_end_matches(':').trim();
    let (name, bases) = rest.split_once('(').map_or((rest, ""), |(n, b)| (n.trim(), b));
    let kind = if decs.iter().any(|d| d.contains("dataclass")) {
        PyRecordKind::Dataclass
    } else if bases.contains("TypedDict") {
        PyRecordKind::TypedDict
    } else if bases.contains("NamedTuple") {
        PyRecordKind::NamedTuple
    } else if bases.contains("Protocol") {
        PyRecordKind::Protocol
    } else {
        PyRecordKind::Class
    };
    let body = &lines[hdr_end..body_end];
    let m_ind =
        body.iter().find(|l| !l.trim().is_empty() && !l.trim().starts_with('#')).map_or(4, |l| indent_of(l));
    let (mut fields, mut init, mut call, mut m_decs, mut j) = (Vec::new(), None, None, Vec::new(), hdr_end);
    while j < body_end {
        let t = lines[j].trim();
        if t.is_empty() || t.starts_with('#') || indent_of(lines[j]) != m_ind {
            j += 1;
        } else if t.starts_with('@') {
            m_decs.push(t);
            j += 1;
        } else if t.starts_with("def ") || t.starts_with("async def ") {
            let (f, next) = parse_func(lines, j, m_ind, &std::mem::take(&mut m_decs));
            if let Some(f) = f {
                if f.name == "__init__" {
                    init = Some(f);
                } else if f.name == "__call__" {
                    call = Some(f);
                }
            }
            j = next;
        } else {
            m_decs.clear();
            let clean = strip_py_line(t, false);
            let s = clean.trim();
            if let Some(k) = find_top(s, ':', 0)
                && is_ident(s[..k].trim())
            {
                let r = &s[k + 1..];
                let ann = find_top(r, '=', 0).map_or(r, |e| &r[..e]).trim();
                if !ann.is_empty() {
                    fields.push(PyField { name: s[..k].trim().into(), annotation: ann.into() });
                }
            }
            j += 1;
        }
    }
    let source = decs.iter().chain(&lines[start..body_end]).copied().collect::<Vec<_>>().join("\n");
    (Some(PyClass { name: name.into(), kind, doc: docstring(body), fields, init, call, source }), body_end)
}

fn collect_balanced(lines: &[&str], start: usize, colon: bool) -> (usize, String) {
    let (mut buf, mut depth, mut i) = (String::new(), 0i32, start);
    while i < lines.len() {
        let code = strip_py_line(lines[i], false);
        depth += code.chars().map(brace_delta).sum::<i32>();
        if !buf.is_empty() {
            buf.push(if colon { ' ' } else { '\n' });
        }
        buf.push_str(if colon { code.trim() } else { lines[i] });
        i += 1;
        if depth <= 0 && (!colon || code.trim_end().ends_with(':')) {
            break;
        }
    }
    (i, buf)
}
fn block_end(lines: &[&str], start: usize, base: usize) -> usize {
    (start..lines.len())
        .find(|&i| {
            !lines[i].trim().is_empty() && !lines[i].trim().starts_with('#') && indent_of(lines[i]) <= base
        })
        .unwrap_or(lines.len())
}
fn docstring(body: &[&str]) -> Option<String> {
    let idx = body.iter().position(|l| !l.trim().is_empty() && !l.trim().starts_with('#'))?;
    let t = body[idx].trim();
    let q = (t.starts_with("\"\"\"") || t.starts_with("'''")).then(|| &t[..3])?;
    if let Some(end) = t[3..].find(q) {
        return Some(t[3..3 + end].trim().into());
    }
    let end = (idx + 1..body.len()).find(|&k| body[k].contains(q)).unwrap_or(body.len());
    let tail = body.get(end).and_then(|l| l.split_once(q).map(|x| x.0));
    let parts: Vec<&str> =
        [&t[3..]].into_iter().chain(body[idx + 1..end].iter().copied()).chain(tail).collect();
    Some(parts.join("\n").trim().into())
}

fn has_yield(body: &[&str], outer: usize) -> bool {
    let (mut skip, mut triple) = (None::<usize>, None::<&str>);
    for line in body {
        let (t, ind) = (line.trim(), indent_of(line));
        if t.is_empty() || t.starts_with('#') || skip.is_some_and(|si| ind > si) {
            continue;
        }
        if let Some(q) = triple {
            triple = (!t.contains(q)).then_some(q);
            continue;
        }
        let nested = t.starts_with("def ") || t.starts_with("async def ") || t.starts_with("class ");
        skip = (ind > outer && nested).then_some(ind);
        triple = ["\"\"\"", "'''"].into_iter().find(|q| t.find(q).is_some_and(|p| !t[p + 3..].contains(q)));
        if skip.is_none()
            && triple.is_none()
            && strip_py_line(t, true)
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .any(|w| w == "yield")
        {
            return true;
        }
    }
    false
}

fn indent_of(s: &str) -> usize {
    s.bytes().take_while(|b| *b == b' ' || *b == b'\t').count()
}
