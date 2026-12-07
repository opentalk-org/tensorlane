//! Cross-file Python symbol reachability and PEP 723 `# /// script` dependency hashing.
use crate::dag::{brace_delta, is_ident, strip_py_line};
use crate::pyast::{PyModule, PySymbol, parse_python};
use fg_logic::value_edge::{FileSummary, fold_fn_hash};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::UNIX_EPOCH;

type Ref = (PathBuf, String);
type Str2 = (String, String);
type Stat = (u128, u64, u64);
type Memo<T> = OnceLock<Mutex<HashMap<PathBuf, (Stat, Arc<T>)>>>;
#[derive(Clone)]
enum PyImport {
    Mod(String, Option<String>),
    From(usize, String, String, String),
}
struct ParsedFile(PyModule, Vec<PyImport>, Vec<String>);
struct Walker {
    root: PathBuf,
    proj: PathBuf,
    cache: BTreeMap<PathBuf, Arc<ParsedFile>>,
    seen: BTreeSet<Ref>,
    q: VecDeque<Ref>,
}
fn file_stat(p: &Path) -> Option<Stat> {
    let m = std::fs::metadata(p).ok()?;
    let mt = m.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
    #[cfg(unix)]
    let ino = std::os::unix::fs::MetadataExt::ino(&m);
    #[cfg(not(unix))]
    let ino = 0;
    Some((mt, m.len(), ino))
}
fn cached<T>(m: &Memo<T>, p: &Path, parse: impl FnOnce(&str) -> T) -> Option<Arc<T>> {
    let st = file_stat(p)?;
    let map = m.get_or_init(Default::default);
    if let Some(hit) = map.lock().unwrap().get(p).filter(|e| e.0 == st) {
        return Some(hit.1.clone());
    }
    let val = Arc::new(parse(&std::fs::read_to_string(p).ok()?));
    (map.lock().unwrap().insert(p.to_path_buf(), (st, val.clone())), Some(val)).1
}
impl Walker {
    fn load(&mut self, p: &Path) -> bool {
        static PARSE: Memo<ParsedFile> = OnceLock::new();
        let false = self.cache.contains_key(p) else { return true };
        let f = |r: &str| ParsedFile(parse_python(r), parse_imports(r, true), parse_pep723_block(r));
        let Some(pf) = cached(&PARSE, p, f) else { return false };
        (self.cache.insert(p.to_path_buf(), pf), true).1
    }
    fn enqueue(&mut self, t: &Path, sym: &str) -> bool {
        if !self.load(t) || self.cache.get(t).and_then(|pf| sym_src(pf, sym)).is_none() {
            return false;
        }
        let k = (t.to_path_buf(), sym.into());
        let _ = self.seen.insert(k.clone()).then(|| self.q.push_back(k));
        true
    }
    fn resolve(&self, cur: &Path, level: usize, module: &str) -> Option<PathBuf> {
        let in_dir = |base: &Path| {
            let p = module.split('.').filter(|s| !s.is_empty()).fold(base.to_path_buf(), |a, s| a.join(s));
            let py = (!module.is_empty() && p.with_extension("py").is_file()).then(|| p.with_extension("py"));
            py.or_else(|| p.join("__init__.py").is_file().then(|| p.join("__init__.py")))
        };
        let found = if level > 0 {
            (1..level).try_fold(cur.parent()?, |d, _| d.parent()).and_then(in_dir)
        } else {
            let dirs = [cur.parent(), Some(self.root.as_path()), Some(self.proj.as_path())];
            dirs.into_iter().flatten().find_map(in_dir)
        };
        found.map(|p| norm_path(&p))
    }
    fn follow(&mut self, f: &Path, lvl: usize, m: &str, pfx: &str, dot: &[Str2], e: &mut Vec<Ref>) {
        let Some(t) = dot.iter().any(|(p, _)| p == pfx).then(|| self.resolve(f, lvl, m)).flatten() else {
            return;
        };
        for (_, a) in dot.iter().filter(|(p, _)| p == pfx) {
            let _ = self.enqueue(&t, a).then(|| e.push((t.clone(), a.clone())));
        }
    }
}
/// Compute a deterministic op key and sorted reached `"<rel_path>:<symbol>"` list for `symbol_name`.
pub fn op_key_for_path(path: &Path, symbol_name: &str) -> Option<(Key, Vec<String>)> {
    let root = norm_path(if path.is_dir() { path } else { path.parent().unwrap_or(Path::new(".")) });
    let proj = std::iter::successors(Some(root.as_path()), |d| d.parent())
        .take(7)
        .find(|d| d.join("fg.toml").is_file() || d.join(".git").exists())
        .map_or_else(|| root.clone(), norm_path);
    let mut w = Walker { root, proj, cache: BTreeMap::new(), seen: BTreeSet::new(), q: VecDeque::new() };
    let is_py = |p: &Path| matches!(p.extension().and_then(|s| s.to_str()), Some("py" | "pyi"));
    let mut files: Vec<PathBuf> = if path.is_dir() {
        std::fs::read_dir(path).ok()?.filter_map(|e| Some(e.ok()?.path())).filter(|p| is_py(p)).collect()
    } else {
        vec![path.to_path_buf()]
    };
    files.sort();
    let entry = files
        .into_iter()
        .map(|p| norm_path(&p))
        .find(|p| w.load(p) && w.cache.get(p).is_some_and(|pf| pf.0.symbols.contains_key(symbol_name)))?;
    w.enqueue(&entry, symbol_name);
    let (mut reached_files, mut raw_refs, mut file_pkgs) =
        (BTreeSet::new(), BTreeMap::<Ref, Vec<Ref>>::new(), BTreeMap::<PathBuf, BTreeSet<String>>::new());
    let add_pkg = |pkgs: &mut BTreeSet<String>, m: &str| {
        if let Some(top) = m.split('.').next().filter(|s| !s.is_empty()) {
            pkgs.insert(top.to_ascii_lowercase());
        }
    };
    while let Some((file, sym)) = w.q.pop_front() {
        reached_files.insert(file.clone());
        let Some(src) = sym_src(w.cache.get(&file)?, &sym).map(str::to_owned) else { continue };
        let imps: Vec<_> = w.cache.get(&file)?.1.iter().cloned().chain(parse_imports(&src, false)).collect();
        let (idents, dotted) = scan_refs(&src);
        let mut edges: Vec<_> = idents
            .iter()
            .filter(|id| *id != &sym && w.enqueue(&file, id))
            .map(|id| (file.clone(), id.clone()))
            .collect();
        let pkgs = file_pkgs.entry(file.clone()).or_default();
        for imp in &imps {
            match imp {
                PyImport::From(lvl, m, orig, alias) => {
                    if let Some(t) = w.resolve(&file, *lvl, m) {
                        if orig == "*" {
                            edges.extend(
                                idents
                                    .iter()
                                    .filter(|id| w.enqueue(&t, id))
                                    .map(|id| (t.clone(), id.clone())),
                            );
                        } else if idents.contains(alias) && w.enqueue(&t, orig) {
                            edges.push((t.clone(), orig.clone()));
                        }
                    } else if *lvl == 0 {
                        add_pkg(pkgs, m);
                    }
                    if orig != "*" {
                        let sub = if m.is_empty() { orig.clone() } else { format!("{m}.{orig}") };
                        w.follow(&file, *lvl, &sub, alias, &dotted, &mut edges);
                    }
                }
                PyImport::Mod(m, alias) => {
                    if w.resolve(&file, 0, m).is_some() {
                        w.follow(&file, 0, m, alias.as_deref().unwrap_or(m), &dotted, &mut edges);
                    } else {
                        add_pkg(pkgs, m);
                    }
                }
            }
        }
        raw_refs.insert((file, sym), edges);
    }
    let rel = |f: &Path| {
        f.strip_prefix(&w.root)
            .or_else(|_| f.strip_prefix(&w.proj))
            .unwrap_or_else(|_| f.file_name().map(Path::new).unwrap_or(f))
            .to_string_lossy()
            .replace('\\', "/")
    };
    let mut reached: Vec<_> = w.seen.iter().map(|(f, s)| format!("{}:{s}", rel(f))).collect();
    reached.sort();
    // Path-independent per-file summaries keyed by hash of reached symbols only.
    let mut by_file: BTreeMap<PathBuf, BTreeMap<String, Key>> = BTreeMap::new();
    for (file, sym) in &w.seen {
        let src = w.cache.get(file).and_then(|pf| sym_src(pf, sym)).unwrap_or("");
        let h = Key::derive(Domain::Op, &[sym.as_bytes(), &normalize_py_source(src)]);
        by_file.entry(file.clone()).or_default().insert(sym.clone(), h);
    }
    let file_keys: HashMap<PathBuf, (String, Key)> = by_file
        .iter()
        .map(|(file, syms)| {
            let mut h = blake3::Hasher::new();
            syms.iter().for_each(|(s, k)| _ = h.update(s.as_bytes()).update(b"\0").update(&k.0));
            let fh = Key(h.finalize().as_bytes()[..16].try_into().unwrap());
            (file.clone(), (fh.to_string(), fh))
        })
        .collect();
    let mut summaries: BTreeMap<String, FileSummary> = BTreeMap::new();
    for (file, syms) in by_file {
        let (fk, fh) = file_keys[&file].clone();
        let e = summaries.entry(fk.clone()).or_insert_with(|| FileSummary {
            path: fk,
            file_hash: fh,
            ..Default::default()
        });
        e.symbols.extend(syms);
        e.imported_pkgs.extend(file_pkgs.remove(&file).into_iter().flatten());
    }
    for ((file, sym), edges) in raw_refs {
        let mapped = edges.into_iter().filter_map(|(tf, ts)| Some((file_keys.get(&tf)?.0.clone(), ts)));
        summaries.get_mut(&file_keys[&file].0)?.refs.entry(sym).or_default().extend(mapped);
    }
    let mut pep_h = (blake3::Hasher::new(), false);
    pep_h.0.update(b"pep723\0");
    for l in reached_files.iter().filter_map(|f| w.cache.get(f)).flat_map(|pf| &pf.2) {
        (pep_h.0.update(l.as_bytes()).update(b"\n"), pep_h.1 = true);
    }
    let dep = pep_h.1.then(|| *pep_h.0.finalize().as_bytes());
    let shape = match w.cache.get(&entry)?.0.symbols.get(symbol_name)? {
        PySymbol::Func(f) => format!("fn:{}:{}", f.is_async, f.is_generator),
        rs @ PySymbol::Class(c) => format!("cls:{:?}:{}", c.kind, rs.is_generator()),
    };
    let init = [shape.as_bytes(), &[0], dep.as_ref().map_or(&[][..], |d| d)].concat();
    let dir = entry.parent().unwrap_or(&w.root);
    let lock = if dep.is_some() { BTreeMap::new() } else { (*load_uv_lock(dir)).clone() };
    Some((fold_fn_hash(&file_keys[&entry].0, symbol_name, &summaries, &init, &lock).ok()?, reached))
}
const OP2: [&[u8; 2]; 19] = [
    b"==", b"!=", b"<=", b">=", b"->", b":=", b"**", b"//", b"<<", b">>", b"+=", b"-=", b"*=", b"/=", b"%=",
    b"&=", b"|=", b"^=", b"@=",
];
/// Tokenize Python source, stripping comments/whitespace/line-breaks and normalizing indentation.
fn normalize_py_source(src: &str) -> Vec<u8> {
    let (b, mut i, mut depth) = (src.as_bytes(), 0usize, 0usize);
    let (mut out, mut indents, mut at_sol) = (Vec::with_capacity(src.len()), Vec::<usize>::new(), true);
    let push = |o: &mut Vec<u8>, tok: &[u8]| (o.extend_from_slice(tok), o.push(0));
    while i < b.len() {
        if at_sol && depth == 0 {
            let (mut ind, mut j) = (0usize, i);
            while j < b.len() && matches!(b[j], b' ' | b'\t') {
                (ind += if b[j] == b'\t' { 4 } else { 1 }, j += 1);
            }
            if j >= b.len() || matches!(b[j], b'\n' | b'\r' | b'#') {
                i = b[j..].iter().position(|&c| c == b'\n').map_or(b.len(), |k| j + k + 1);
                continue;
            }
            if indents.is_empty() || ind > *indents.last().unwrap() {
                let _ = (!indents.is_empty()).then(|| push(&mut out, b"\x01IN"));
                indents.push(ind);
            } else {
                while indents.len() > 1 && ind < *indents.last().unwrap() {
                    (indents.pop(), push(&mut out, b"\x01OUT"));
                }
            }
            (i, at_sol) = (j, false);
        }
        match b[i] {
            b' ' | b'\t' | b'\r' => i += 1,
            b'\\' if i + 1 < b.len() && matches!(b[i + 1], b'\n' | b'\r') => {
                i = b[i + 1..].iter().position(|&c| c == b'\n').map_or(b.len(), |k| i + k + 2);
            }
            b'\n' => (i += 1, at_sol |= depth == 0).0,
            b'#' => i = b[i..].iter().position(|&c| c == b'\n').map_or(b.len(), |k| i + k),
            b'\'' | b'"' => {
                let (q, start) = (b[i], i);
                let n = if b[i..].starts_with(&[q, q, q]) { 3 } else { 1 };
                i += n;
                while i < b.len() {
                    if b[i] == b'\\' && i + 1 < b.len() {
                        i += 2;
                    } else if b[i..].starts_with(&[q; 3][..n]) {
                        i += n;
                        break;
                    } else {
                        i += 1;
                    }
                }
                push(&mut out, &b[start..i]);
            }
            c if c.is_ascii_alphanumeric() || c == b'_' => {
                let e = b[i..]
                    .iter()
                    .position(|c| !c.is_ascii_alphanumeric() && *c != b'_')
                    .map_or(b.len(), |k| i + k);
                (push(&mut out, &b[i..e]), i = e);
            }
            c => {
                depth = match c {
                    b'(' | b'[' | b'{' => depth + 1,
                    b')' | b']' | b'}' => depth.saturating_sub(1),
                    _ => depth,
                };
                let len = if i + 1 < b.len() && OP2.iter().any(|o| *o == &b[i..i + 2]) { 2 } else { 1 };
                (push(&mut out, &b[i..i + len]), i += len);
            }
        }
    }
    while indents.len() > 1 {
        (indents.pop(), push(&mut out, b"\x01OUT"));
    }
    out
}
fn load_uv_lock(start: &Path) -> Arc<BTreeMap<String, String>> {
    static LOCK: Memo<BTreeMap<String, String>> = OnceLock::new();
    std::iter::successors(Some(start), |d| d.parent())
        .take(9)
        .find_map(|d| cached(&LOCK, &d.join("uv.lock"), parse_uv_lock))
        .unwrap_or_default()
}
fn parse_uv_lock(raw: &str) -> BTreeMap<String, String> {
    let (mut pkgs, mut in_pkg, mut name, mut ver) = (BTreeMap::new(), false, None::<String>, None::<String>);
    let flush = |pkgs: &mut BTreeMap<String, String>, name: &mut Option<String>, ver: &mut Option<String>| {
        if let (Some(n), Some(v)) = (name.take(), ver.take()) {
            let low = n.to_ascii_lowercase();
            (pkgs.insert(low.replace(['-', '.'], "_"), v.clone()), pkgs.insert(low, v));
        }
    };
    let val = |s: &str| {
        s.trim_start().strip_prefix('=')?.trim().strip_prefix('"')?.strip_suffix('"').map(str::to_owned)
    };
    for line in raw.lines().map(str::trim) {
        if line == "[[package]]" || line.starts_with('[') {
            (flush(&mut pkgs, &mut name, &mut ver), in_pkg = line == "[[package]]");
        } else if in_pkg {
            name = line.strip_prefix("name").and_then(val).or(name);
            ver = line.strip_prefix("version").and_then(val).or(ver);
        }
    }
    (flush(&mut pkgs, &mut name, &mut ver), pkgs).1
}
fn sym_src<'a>(pf: &'a ParsedFile, name: &str) -> Option<&'a str> {
    match pf.0.symbols.get(name) {
        Some(PySymbol::Func(f)) => Some(&f.source),
        Some(PySymbol::Class(c)) => Some(&c.source),
        None => pf.0.globals.get(name).map(String::as_str),
    }
}
fn scan_refs(src: &str) -> (BTreeSet<String>, Vec<Str2>) {
    let (mut idents, mut dotted) = (BTreeSet::new(), Vec::new());
    for line in src.lines().map(|l| strip_py_line(l, true)) {
        for tok in line.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.') {
            let parts: Vec<&str> = tok.split('.').collect();
            let true = parts.first().copied().is_some_and(is_ident) else { continue };
            idents.insert(parts[0].into());
            for i in 1..parts.len() {
                let true = is_ident(parts[i]) else { break };
                dotted.push((parts[..i].join("."), parts[i].into()));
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
            (stmt.push(' '), stmt.push_str(next.trim()), i += 1);
        }
        if let Some(rest) = stmt.strip_prefix("import ") {
            for p in rest.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (m, a) =
                    p.split_once(" as ").map_or((p, None), |(m, a)| (m.trim(), Some(a.trim().into())));
                let _ = (!m.is_empty()).then(|| out.push(PyImport::Mod(m.into(), a)));
            }
        } else if let Some((lhs, rhs)) = stmt.strip_prefix("from ").and_then(|r| r.split_once(" import ")) {
            let lhs = lhs.trim();
            let level = lhs.bytes().take_while(|&b| b == b'.').count();
            let module = lhs[level..].trim().to_string();
            let inner = rhs.trim().trim_start_matches('(').trim_end_matches(')');
            for p in inner.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (o, a) = p.split_once(" as ").map_or((p, p), |(o, a)| (o.trim(), a.trim()));
                let _ = (!o.is_empty())
                    .then(|| out.push(PyImport::From(level, module.clone(), o.into(), a.into())));
            }
        }
    }
    out
}
fn parse_pep723_block(raw: &str) -> Vec<String> {
    let mut lines = raw.lines();
    let true = lines.any(|l| l.trim_end() == "# /// script") else { return Vec::new() };
    lines
        .take_while(|l| l.trim_end() != "# ///")
        .filter_map(|l| {
            let body = l.strip_prefix("# ").or_else(|| l.strip_prefix('#')).unwrap_or("");
            let trimmed = strip_py_line(body, false);
            (!trimmed.trim().is_empty()).then(|| trimmed.trim().to_owned())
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
