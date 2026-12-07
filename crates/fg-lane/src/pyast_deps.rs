//! Cross-file Python symbol reachability and PEP 723 `# /// script` dependency hashing.

use crate::dag::{brace_delta, is_ident, strip_py_line};
use crate::pyast::{PyModule, PySymbol, parse_python};
use fg_logic::keys;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::UNIX_EPOCH;

#[derive(Clone)]
enum PyImport {
    Module { module: String, alias: Option<String> },
    From { level: usize, module: String, orig: String, alias: String },
}

struct ParsedFile {
    module: PyModule,
    imports: Vec<PyImport>,
    pep723_block: Vec<String>,
}

struct Walker {
    root: PathBuf,
    proj: PathBuf,
    cache: BTreeMap<PathBuf, Arc<ParsedFile>>,
    seen: BTreeSet<(PathBuf, String)>,
    q: VecDeque<(PathBuf, String)>,
}

type ParseMemo = Mutex<HashMap<PathBuf, (u128, u64, Arc<ParsedFile>)>>;

fn parse_memo() -> &'static ParseMemo {
    static MEMO: OnceLock<ParseMemo> = OnceLock::new();
    MEMO.get_or_init(|| Mutex::new(HashMap::new()))
}

impl Walker {
    fn load(&mut self, p: &Path) -> bool {
        if self.cache.contains_key(p) {
            return true;
        }
        let Ok(meta) = std::fs::metadata(p) else { return false };
        let mtime =
            meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
        let size = meta.len();
        if let Some(hit) = parse_memo().lock().unwrap().get(p).filter(|e| e.0 == mtime && e.1 == size) {
            self.cache.insert(p.to_path_buf(), hit.2.clone());
            return true;
        }
        let Ok(raw) = std::fs::read_to_string(p) else { return false };
        let parsed = Arc::new(ParsedFile {
            module: parse_python(&raw),
            imports: parse_imports(&raw, true),
            pep723_block: parse_pep723_block(&raw),
        });
        parse_memo().lock().unwrap().insert(p.to_path_buf(), (mtime, size, parsed.clone()));
        self.cache.insert(p.to_path_buf(), parsed);
        true
    }

    fn enqueue(&mut self, target: &Path, sym: &str) {
        if self.load(target)
            && self.cache.get(target).and_then(|pf| sym_src(pf, sym)).is_some()
            && self.seen.insert((target.to_path_buf(), sym.into()))
        {
            self.q.push_back((target.to_path_buf(), sym.into()));
        }
    }

    fn resolve(&self, cur: &Path, level: usize, module: &str) -> Option<PathBuf> {
        let in_dir = |base: &Path| {
            let p = module.split('.').filter(|s| !s.is_empty()).fold(base.to_path_buf(), |a, s| a.join(s));
            if !module.is_empty() && p.with_extension("py").is_file() {
                Some(p.with_extension("py"))
            } else {
                p.join("__init__.py").is_file().then(|| p.join("__init__.py"))
            }
        };
        let found = if level > 0 {
            (1..level).try_fold(cur.parent()?, |d, _| d.parent()).and_then(in_dir)
        } else {
            [cur.parent(), Some(self.root.as_path()), Some(self.proj.as_path())]
                .into_iter()
                .flatten()
                .find_map(in_dir)
        };
        found.map(|p| norm_path(&p))
    }

    fn follow_attrs(&mut self, file: &Path, lvl: usize, m: &str, pfx: &str, dotted: &[(String, String)]) {
        if dotted.iter().any(|(p, _)| p == pfx)
            && let Some(t) = self.resolve(file, lvl, m)
        {
            dotted.iter().filter(|(p, _)| p == pfx).for_each(|(_, a)| self.enqueue(&t, a));
        }
    }
}

/// Compute a deterministic op key and sorted reached `"<rel_path>:<symbol>"` list for `symbol_name`.
pub fn op_key_for_path(path: &Path, symbol_name: &str) -> Option<(Key, Vec<String>)> {
    let root = norm_path(if path.is_dir() { path } else { path.parent().unwrap_or(Path::new(".")) });
    let proj = find_project_root(&root).unwrap_or_else(|| root.clone());
    let mut w = Walker { root, proj, cache: BTreeMap::new(), seen: BTreeSet::new(), q: VecDeque::new() };
    let mut files: Vec<PathBuf> = if path.is_dir() {
        std::fs::read_dir(path)
            .ok()?
            .filter_map(|e| Some(e.ok()?.path()))
            .filter(|p| matches!(p.extension().and_then(|s| s.to_str()), Some("py" | "pyi")))
            .collect()
    } else {
        vec![path.to_path_buf()]
    };
    files.sort();
    let entry = files.into_iter().map(|p| norm_path(&p)).find(|p| {
        w.load(p) && w.cache.get(p).is_some_and(|pf| pf.module.symbols.contains_key(symbol_name))
    })?;
    w.enqueue(&entry, symbol_name);

    let mut reached_files = BTreeSet::new();
    while let Some((file, sym)) = w.q.pop_front() {
        reached_files.insert(file.clone());
        let Some(src) = sym_src(w.cache.get(&file)?, &sym).map(str::to_owned) else { continue };
        let in_body = parse_imports(&src, false);
        let imps: Vec<PyImport> = w.cache.get(&file)?.imports.iter().cloned().chain(in_body).collect();
        let (idents, dotted) = scan_refs(&src);
        idents.iter().for_each(|id| w.enqueue(&file, id));
        for imp in &imps {
            match imp {
                PyImport::From { level, module, orig, alias } => {
                    if orig == "*" {
                        if let Some(t) = w.resolve(&file, *level, module) {
                            idents.iter().for_each(|id| w.enqueue(&t, id));
                        }
                    } else {
                        if idents.contains(alias)
                            && let Some(t) = w.resolve(&file, *level, module)
                        {
                            w.enqueue(&t, orig);
                        }
                        let sub = if module.is_empty() { orig.clone() } else { format!("{module}.{orig}") };
                        w.follow_attrs(&file, *level, &sub, alias, &dotted);
                    }
                }
                PyImport::Module { module, alias } => {
                    w.follow_attrs(&file, 0, module, alias.as_deref().unwrap_or(module), &dotted);
                }
            }
        }
    }

    let mut labeled: Vec<(String, PathBuf, String)> = std::mem::take(&mut w.seen)
        .into_iter()
        .map(|(f, s)| {
            let rel = f
                .strip_prefix(&w.root)
                .or_else(|_| f.strip_prefix(&w.proj))
                .unwrap_or_else(|_| f.file_name().map(Path::new).unwrap_or(&f));
            (format!("{}:{s}", rel.to_string_lossy().replace('\\', "/")), f, s)
        })
        .collect();
    labeled.sort_by(|a, b| a.0.cmp(&b.0));
    let (mut code_h, mut reached) = (blake3::Hasher::new(), Vec::with_capacity(labeled.len()));
    for (label, file, sym) in &labeled {
        reached.push(label.clone());
        code_h.update(label.as_bytes()).update(b"\0");
        let src = w.cache.get(file).and_then(|pf| sym_src(pf, sym)).unwrap_or("");
        for l in src.lines().map(|l| strip_py_line(l, false)).filter(|l| !l.trim().is_empty()) {
            code_h.update(l.trim_end().as_bytes()).update(b"\n");
        }
        code_h.update(b"\0");
    }

    let pep723: Vec<String> = reached_files
        .iter()
        .filter_map(|f| w.cache.get(f))
        .flat_map(|pf| pf.pep723_block.iter().cloned())
        .collect();
    let dep = compute_pep723_hash(&pep723);
    let root_sym = w.cache.get(&entry)?.module.symbols.get(symbol_name)?;
    let shape = match root_sym {
        PySymbol::Func(f) => format!("fn:{}:{}", f.is_async, f.is_generator),
        PySymbol::Class(c) => format!("cls:{:?}:{}", c.kind, root_sym.is_generator()),
    };
    Some((
        keys::op_key(
            code_h.finalize().as_bytes(),
            dep.as_ref().map_or(&[][..], |d| &d[..]),
            shape.as_bytes(),
        ),
        reached,
    ))
}

fn sym_src<'a>(pf: &'a ParsedFile, name: &str) -> Option<&'a str> {
    match pf.module.symbols.get(name) {
        Some(PySymbol::Func(f)) => Some(&f.source),
        Some(PySymbol::Class(c)) => Some(&c.source),
        None => pf.module.globals.get(name).map(String::as_str),
    }
}

fn scan_refs(src: &str) -> (BTreeSet<String>, Vec<(String, String)>) {
    let (mut idents, mut dotted) = (BTreeSet::new(), Vec::new());
    for line in src.lines().map(|l| strip_py_line(l, true)) {
        for tok in line.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.') {
            let parts: Vec<&str> = tok.split('.').collect();
            if parts.first().copied().is_some_and(is_ident) {
                idents.insert(parts[0].into());
                for i in 1..parts.len() {
                    if !is_ident(parts[i]) {
                        break;
                    }
                    dotted.push((parts[..i].join("."), parts[i].into()));
                }
            }
        }
    }
    (idents, dotted)
}

fn parse_imports(src: &str, top_only: bool) -> Vec<PyImport> {
    let (lines, mut out, mut i): (Vec<&str>, _, _) = (src.lines().collect(), Vec::new(), 0);
    while i < lines.len() {
        let ind = lines[i].bytes().take_while(|b| matches!(b, b' ' | b'\t')).count();
        let clean = strip_py_line(lines[i], false);
        let t = clean.trim();
        if !(t.starts_with("import ") || t.starts_with("from ")) || (top_only && ind > 0) {
            i += 1;
            continue;
        }
        let (mut stmt, mut depth) = (t.to_string(), t.chars().map(brace_delta).sum::<i32>());
        i += 1;
        while depth > 0 && i < lines.len() {
            let next = strip_py_line(lines[i], false);
            depth += next.chars().map(brace_delta).sum::<i32>();
            stmt.push(' ');
            stmt.push_str(next.trim());
            i += 1;
        }
        if let Some(rest) = stmt.strip_prefix("import ") {
            for p in rest.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (m, a) =
                    p.split_once(" as ").map_or((p, None), |(m, a)| (m.trim(), Some(a.trim().into())));
                if !m.is_empty() {
                    out.push(PyImport::Module { module: m.into(), alias: a });
                }
            }
        } else if let Some((lhs, rhs)) = stmt.strip_prefix("from ").and_then(|r| r.split_once(" import ")) {
            let lhs = lhs.trim();
            let level = lhs.bytes().take_while(|&b| b == b'.').count();
            let module = lhs[level..].trim().to_string();
            let inner = rhs.trim().trim_start_matches('(').trim_end_matches(')');
            for p in inner.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (o, a) = p.split_once(" as ").map_or((p, p), |(o, a)| (o.trim(), a.trim()));
                if !o.is_empty() {
                    out.push(PyImport::From {
                        level,
                        module: module.clone(),
                        orig: o.into(),
                        alias: a.into(),
                    });
                }
            }
        }
    }
    out
}

fn find_project_root(start: &Path) -> Option<PathBuf> {
    let mut cur = Some(start);
    for _ in 0..=6 {
        let dir = cur?;
        if dir.join("fg.toml").is_file() || dir.join(".git").exists() {
            return Some(norm_path(dir));
        }
        cur = dir.parent();
    }
    None
}

fn compute_pep723_hash(lines: &[String]) -> Option<[u8; 32]> {
    if lines.is_empty() {
        return None;
    }
    let mut h = blake3::Hasher::new();
    h.update(b"pep723\0");
    for line in lines {
        h.update(line.as_bytes()).update(b"\n");
    }
    Some(*h.finalize().as_bytes())
}

/// Extract normalized non-comment lines from a PEP 723 `# /// script` block,
/// covering `requires-python`, `dependencies`, and `[tool.uv]` directives.
fn parse_pep723_block(raw: &str) -> Vec<String> {
    let mut lines = raw.lines();
    if !lines.any(|l| l.trim_end() == "# /// script") {
        return Vec::new();
    }
    lines
        .take_while(|l| l.trim_end() != "# ///")
        .filter_map(|line| {
            let body = line.strip_prefix("# ").or_else(|| line.strip_prefix('#')).unwrap_or("");
            let trimmed = strip_py_line(body, false);
            let t = trimmed.trim();
            (!t.is_empty()).then(|| t.to_owned())
        })
        .collect()
}

fn norm_path(path: &Path) -> PathBuf {
    path.components().fold(PathBuf::new(), |mut out, c| {
        match c {
            Component::CurDir => {}
            Component::ParentDir if out.pop() => {}
            other => out.push(other),
        }
        out
    })
}
