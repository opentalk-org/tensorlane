use super::{
    Hash, Map, Repo, Result, Set, Signature, basename, digest, invalid, parent, pytypes, root,
    validate_manifest,
};
use rustpython_ast::{self as ast, Expr, Fold, Stmt, Visitor, text_size::TextRange};
use rustpython_parser::Parse;

pub(super) fn inspect(repo: &mut Repo<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let source = module(repo, file, Some(symbol))?;
    pytypes::signature(&source.suite, symbol).map_err(|e| e.context(file))
}

pub(super) struct Module {
    pub(super) suite: ast::Suite,
    metadata: Option<toml::Value>,
    pub(super) parts: Vec<Part>,
    imports: Vec<Import>,
    ban: Option<&'static str>,
}
pub(super) struct Part {
    label: Option<String>,
    hash: Hash,
    pub(super) refs: Set<String>,
}

pub(super) fn parse(src: &str, file: &str) -> Result<Module> {
    let suite = ast::Suite::parse(src, file).map_err(|e| invalid(format!("{file}: {e}")))?;
    let metadata = script_metadata(file, src).map_err(|e| e.context(file))?;
    let mut scan = Scan::default();
    let mut parts = Vec::with_capacity(suite.len());
    for stmt in &suite {
        let label = match stmt {
            Stmt::FunctionDef(f) => Some(f.name.to_string()),
            Stmt::AsyncFunctionDef(f) => Some(f.name.to_string()),
            Stmt::ClassDef(c) => Some(c.name.to_string()),
            _ => None,
        };
        let norm = Strip.fold(stmt.clone()).unwrap();
        let hash = digest("python", [format!("{norm:?}")]);
        scan.visit_stmt(stmt.clone());
        parts.push(Part { label, hash, refs: std::mem::take(&mut scan.refs) });
    }
    for import in &scan.imports {
        import.directory(file)?;
    }
    Ok(Module { suite, metadata, parts, imports: scan.imports, ban: scan.ban })
}

impl Module {
    pub(super) fn check_script(&self, repo: &mut Repo<'_>, file: &str) -> Result<()> {
        if let Some(script) = &self.metadata {
            let script_lock = format!("{file}.lock");
            if repo.vfs.contains(&script_lock) {
                repo.python_lock(&script_lock, Some(script))?;
            } else if script
                .get("dependencies")
                .and_then(toml::Value::as_array)
                .is_some_and(|deps| !deps.is_empty())
            {
                return Err(invalid(format!("{file} script requires a lock, use tl check --update-lock")));
            }
        }
        Ok(())
    }

    fn fingerprint(&self, symbol: Option<&str>) -> Result<Hash> {
        let metadata = self.metadata.as_ref().map(ToString::to_string).unwrap_or_default();
        let mut code = vec![metadata.as_str()];
        let mut definitions = Map::new();
        let mut reached = Set::new();
        for part in &self.parts {
            if let Some(name) = &part.label
                && symbol.is_some()
            {
                if definitions.insert(name.as_str(), part).is_some() {
                    return Err(invalid(format!("duplicate definition of {name}")));
                }
            } else {
                code.push(&part.hash);
                reached.extend(part.refs.iter().map(String::as_str));
            }
        }
        reached.extend(symbol);
        while let Some(name) = reached.pop_first() {
            if let Some(part) = definitions.remove(name) {
                code.push(&part.hash);
                reached.extend(part.refs.iter().map(String::as_str));
            }
        }
        Ok(digest("python-module", code))
    }
}

pub(super) fn module<'v>(repo: &mut Repo<'v>, file: &str, symbol: Option<&str>) -> Result<&'v Module> {
    let source = repo.vfs.python(file)?;
    if !repo.seen.insert(file.into()) {
        return Ok(source);
    }
    if let Some(reason) = source.ban {
        return Err(invalid(format!("{file}: {reason}")));
    }
    if matches!(basename(file), "_types.py" | "_types.pyi") {
        pytypes::records(repo, &source.suite)?;
    }
    // Imported helpers run in the entry point's interpreter. They cannot
    // contribute packages from an unrelated project or script environment.
    if symbol.is_some() {
        if source.metadata.is_some() {
            source.check_script(repo, file)?;
        } else {
            repo.python_project(file)?;
        }
    }
    repo.record(file, source.fingerprint(symbol).map_err(|e| e.context(file))?);
    for import in &source.imports {
        import.load(repo, file)?;
    }
    Ok(source)
}

struct Strip;
impl Fold<TextRange> for Strip {
    type TargetU = ();
    type UserContext = ();
    type Error = std::convert::Infallible;
    fn will_map_user(&mut self, _: &TextRange) {}
    fn map_user(&mut self, _: TextRange, _: ()) -> std::result::Result<(), Self::Error> {
        Ok(())
    }
}

pub fn metadata(file: &str, src: &str) -> Result<String> {
    Ok(script_metadata(file, src)?.map(|s| s.to_string()).unwrap_or_default())
}

fn script_metadata(file: &str, src: &str) -> Result<Option<toml::Value>> {
    let mut body = String::new();
    let mut inside = false;
    for line in src.lines() {
        if inside {
            if line == "# ///" {
                let value: toml::Value = crate::config::decode(&body, "PEP 723")?;
                validate_manifest(file, &value)?;
                return Ok(Some(value));
            }
            body.push_str(line.strip_prefix('#').ok_or_else(|| invalid("bad PEP 723 script block"))?);
            body.push('\n');
        } else if line == "# /// script" {
            inside = true;
        }
    }
    if inside {
        return Err(invalid("unterminated PEP 723 script block"));
    }
    Ok(None)
}

#[derive(Default)]
struct Scan {
    refs: Set<String>,
    sys: Set<String>,
    imports: Vec<Import>,
    ban: Option<&'static str>,
}

impl Visitor for Scan {
    fn visit_stmt_import(&mut self, s: ast::StmtImport) {
        for alias in s.names {
            if alias.name.as_str() == "sys" {
                self.sys.insert(alias.asname.as_ref().unwrap_or(&alias.name).to_string());
            }
            self.imports.push(Import { module: alias.name.to_string(), level: 0, names: vec![] });
        }
    }
    fn visit_stmt_import_from(&mut self, s: ast::StmtImportFrom) {
        let module = s.module.map(|m| m.to_string()).unwrap_or_default();
        let names = s.names.into_iter().map(|n| n.name.to_string()).collect::<Vec<_>>();
        if module == "sys" && names.iter().any(|name| name == "path" || name == "*") {
            self.ban = Some("sys.path is forbidden");
        }
        self.imports.push(Import { module, level: s.level.map_or(0, |l| l.to_usize()), names });
    }
    fn visit_expr_name(&mut self, n: ast::ExprName) {
        if matches!(n.id.as_str(), "__import__" | "exec" | "eval" | "importlib") {
            self.ban = Some("dynamic Python imports are forbidden");
        }
        self.refs.insert(n.id.to_string());
    }
    fn visit_expr_attribute(&mut self, a: ast::ExprAttribute) {
        if a.attr.as_str() == "path"
            && let Expr::Name(n) = a.value.as_ref()
            && (n.id.as_str() == "sys" || self.sys.contains(n.id.as_str()))
        {
            self.ban = Some("sys.path is forbidden");
        }
        self.generic_visit_expr_attribute(a);
    }
    fn visit_arguments(&mut self, args: ast::Arguments) {
        for arg in args.posonlyargs.into_iter().chain(args.args).chain(args.kwonlyargs) {
            if let Some(d) = arg.default {
                self.visit_expr(*d);
            }
            if let Some(a) = arg.def.annotation {
                self.visit_expr(*a);
            }
        }
    }
    fn visit_keyword(&mut self, k: ast::Keyword) {
        if k.arg.as_ref().is_some_and(|a| a.as_str() == "total")
            && matches!(&k.value,Expr::Constant(c) if c.value==ast::Constant::Bool(false))
        {
            self.ban = Some("total=False is forbidden");
        }
        self.visit_expr(k.value);
    }
    fn visit_withitem(&mut self, item: ast::WithItem) {
        self.visit_expr(item.context_expr);
    }
    fn visit_comprehension(&mut self, clause: ast::Comprehension) {
        // RustPython's default visitor skips the clauses after the result expression.
        self.visit_expr(clause.iter);
        self.visit_expr(clause.target);
        for condition in clause.ifs {
            self.visit_expr(condition);
        }
    }
}

struct Import {
    module: String,
    level: usize,
    names: Vec<String>,
}

impl Import {
    fn directory<'a>(&self, file: &'a str) -> Result<&'a str> {
        let mut dir = if self.level == 0 { root(file) } else { parent(file) };
        for _ in 1..self.level {
            if dir == root(file) {
                return Err(invalid(format!("{file}: relative import escapes repository")));
            }
            dir = parent(dir.trim_end_matches('/'));
        }
        Ok(dir)
    }

    fn load(&self, repo: &mut Repo<'_>, file: &str) -> Result<()> {
        let top = self.module.split('.').next().unwrap_or_default();
        if matches!(top, "importlib" | "runpy" | "imp") {
            return Err(invalid("dynamic Python imports are forbidden"));
        }
        let dir = self.directory(file)?;
        // A relative import also executes the base package initializers.
        for (i, _) in dir.match_indices('/').filter(|(i, _)| *i >= root(file).len()) {
            let init = format!("{}/__init__.py", &dir[..i]);
            if repo.vfs.contains(&init) {
                module(repo, &init, None)?;
            }
        }
        let parts = self.module.split('.').filter(|m| !m.is_empty()).collect::<Vec<_>>();
        let mut prefix = dir.to_owned();
        let mut found = false;
        for (index, segment) in parts.iter().enumerate() {
            prefix.push_str(segment);
            if index + 1 == parts.len() {
                found = load_local(repo, &prefix)?;
            } else {
                let init = format!("{prefix}/__init__.py");
                if repo.vfs.contains(&init) {
                    module(repo, &init, None)?;
                }
            }
            prefix.push('/');
        }
        for name in &self.names {
            if name != "*" {
                found |= load_local(repo, &format!("{prefix}{name}"))?;
            }
        }
        if found {
            return Ok(());
        }
        if self.level == 0 && (stdlib(top) || repo.pinned(file, top) || top == "tensorlane") {
            return Ok(());
        }
        Err(invalid(format!("{file}: unresolved repository or locked import {}", self.module)))
    }
}

fn load_local(repo: &mut Repo<'_>, base: &str) -> Result<bool> {
    for suffix in ["/__init__.py", ".py", ".pyi"] {
        let path = format!("{base}{suffix}");
        if repo.vfs.contains(&path) {
            module(repo, &path, None)?;
            return Ok(true);
        }
    }
    Ok(false)
}

// Static standard-library names keep validation independent of the worker installation.
fn stdlib(name: &str) -> bool {
    const NAMES: &str = "
__future__ abc antigravity argparse array ast asyncio atexit
base64 bdb binascii bisect builtins bz2 cProfile calendar
cmath cmd code codecs codeop collections colorsys compileall
concurrent configparser contextlib contextvars copy copyreg csv ctypes
curses dataclasses datetime dbm decimal difflib dis doctest
email encodings ensurepip enum errno faulthandler fcntl filecmp
fileinput fnmatch fractions ftplib functools gc genericpath getopt
getpass gettext glob graphlib grp gzip hashlib heapq
hmac html http idlelib imaplib importlib inspect io
ipaddress itertools json keyword linecache locale logging lzma
mailbox marshal math mimetypes mmap modulefinder msvcrt multiprocessing
netrc nt ntpath nturl2path numbers opcode operator optparse
os pathlib pdb pickle pickletools pkgutil platform plistlib
poplib posix posixpath pprint profile pstats pty pwd
py_compile pyclbr pydoc pydoc_data pyexpat queue quopri random
re readline reprlib resource rlcompleter runpy sched secrets
select selectors shelve shlex shutil signal site smtplib
socket socketserver sqlite3 sre_compile sre_constants sre_parse ssl stat
statistics string stringprep struct subprocess symtable sys sysconfig
syslog tabnanny tarfile tempfile termios textwrap this threading
time timeit tkinter token tokenize tomllib trace traceback
tracemalloc tty turtle turtledemo types typing unicodedata unittest
urllib uuid venv warnings wave weakref webbrowser winreg
winsound wsgiref xml xmlrpc zipapp zipfile zipimport zlib
zoneinfo
";
    NAMES.split_whitespace().any(|s| s == name)
}
