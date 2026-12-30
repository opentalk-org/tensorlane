mod actors;
mod dependencies;
mod file_inputs;
mod mixed;
mod mounts;
mod packages;
mod project;
mod scalars;
use super::fixtures::no_sql;
use crate::{Frontend, tests::inspect};
use std::cell::{Cell, RefCell};
use tl_core::{Map, Result};
use tl_source::{InMemoryVfs, Vfs};

#[derive(Default)]
struct Counted {
    repo: InMemoryVfs,
    listings: Cell<usize>,
    reads: RefCell<Map<String, usize>>,
}
impl Vfs for Counted {
    fn paths(&self) -> Vec<String> {
        self.listings.set(self.listings.get() + 1);
        self.repo.paths().into_iter().filter(|p| !p.starts_with("hidden")).collect()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        *self.reads.borrow_mut().entry(path.to_string()).or_default() += 1;
        self.repo.read(path)
    }
}

#[test]
fn python_parser_locations_survive_cache_hits_and_same_width_edits() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("entry.tlane", "let samples=[1,2]");
    let shared = tl_leaf::PythonSyntax::default();
    let check = |repo: &InMemoryVfs| Frontend::new(no_sql).with_python_syntax(shared.clone()).check(repo);
    for (text, line, column) in [
        ("def f(:", 1, 7),
        ("# 🐟\r\ndef café(:", 2, 10),
        ("# 🐟\r\ndef café(:", 2, 10),
        ("# 🐟\r\ndef prior(:", 2, 11),
    ] {
        repo.add("model.py", text);
        let report = check(&repo)?;
        assert!(report.compilation.is_none());
        let [diagnostic] = report.diagnostics.as_slice() else {
            panic!("expected one parser error: {:?}", report.diagnostics);
        };
        assert_eq!(diagnostic.file, "model.py");
        assert_eq!(diagnostic.code, "source");
        assert_eq!(diagnostic.offset, text.find(':').unwrap(), "{text}");
        assert_eq!(diagnostic.line, line);
        assert_eq!(diagnostic.column, column);
    }
    repo.add("model.py", "def f(): pass");
    assert!(check(&repo)?.compilation.is_some());
    Ok(())
}

#[test]
fn unlisted_sources_are_never_requested() {
    for (name, src) in
        [("hidden.py", "def f(x:int)->int: return x"), ("hidden.rs", "pub fn f(x:i64)->i64 {x}")]
    {
        let mut v = Counted::default();
        v.repo.add(name, src);
        v.repo.add("main.tlane", format!("from \"{name}\" import f\nlet a=[1] let b=f(a.value)"));
        assert!(Frontend::new(no_sql).compile(&v).is_err());
        assert!(inspect(&v, name, "f").is_err());
        assert!(!v.reads.borrow().contains_key(name));
    }
    let mut v = Counted::default();
    v.repo.add("lib.rs", r#"const CONTENT: &str = include_str!("hidden.txt");"#);
    v.repo.add("hidden.txt", "unlisted");
    assert!(Frontend::new(no_sql).compile(&v).is_err());
    assert!(!v.reads.borrow().contains_key("hidden.txt"));
}

#[test]
fn compilation_lists_once_and_reads_each_source_once() {
    let mut v = Counted::default();
    v.repo.add("tl.toml", "[project]\nbranch=\"main\"");
    v.repo.add("data.parquet", "unrelated");
    for i in 0..100 {
        let k = 5 * i;
        let mut src = String::new();
        for j in k..k + 5 {
            let path = format!("ops/op{j}.py");
            src += &format!("from \"{path}\" import f{j}\n");
            v.repo.add(&path, format!("def f{j}(x:int)->int:\n    return x + {j}\n"));
        }
        src += &format!(
            "let item=[{i}] let a=item extend {{ x=f{k}(item.value) y=f{}(item.value)}}
            let b=f{}(a.x) let c=f{}(b.value) let d=f{}(c.value)",
            k + 1,
            k + 2,
            k + 3,
            k + 4
        );
        v.repo.add(&format!("{i}.tlane"), src);
    }
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&v).unwrap();
    assert_eq!((graph.nodes.len(), map.tables.len()), (600, 500));
    assert_eq!(v.listings.get(), 1);
    let reads = v.reads.into_inner();
    assert_eq!(reads.len(), 601);
    assert!(!reads.contains_key("data.parquet"));
    assert!(reads.values().all(|n| *n == 1));
}

#[test]
fn cached_syntax_rechecks_files_dependencies_and_locks() -> Result<()> {
    let mut v = InMemoryVfs::default();
    v.add("main.tlane", "from \"ops.py\" import f\nlet a=[1] let b=f(a.value)");
    v.add("ops.py", "import helper\ndef f(x:int)->int: return helper.op(x)");
    v.add("helper.py", "def op(x:int)->int: return x + 1");
    let mut frontend = Frontend::new(no_sql);
    let mut id = |v: &InMemoryVfs| -> Result<_> {
        let m = frontend.compile(v)?.names;
        Ok(m.tables["main.tlane:b"].row.node.clone())
    };
    let initial = id(&v)?;
    assert_eq!(id(&v)?, initial);
    v.add("helper.py", "def op(x:int)->int: return x + 2");
    let changed = id(&v)?;
    assert_ne!(initial, changed);
    assert_eq!(changed, Frontend::new(no_sql).compile(&v)?.names.tables["main.tlane:b"].row.node);
    v.add("uv.lock", "version=1");
    assert_ne!(id(&v)?, changed);
    v.0.remove("helper.py");
    assert!(id(&v).is_err());
    v.add("helper.py", "import sys\nsys.path.append('outside')");
    assert!(id(&v).is_err());
    v.add("helper.py", "def op(x:int)->int: return x + 2");
    v.add("tl.toml", "[python]\nlockfile='missing.lock'");
    assert!(id(&v).is_err());
    Ok(())
}

#[test]
fn python_tooling_is_parsed_but_only_operation_imports_run_in_a_worker() {
    let mut repo = InMemoryVfs::default();
    let mut compiler = Frontend::new(no_sql);
    repo.add("main.tlane", "from \"leaf.py\" import f\nlet a=[1] let b=f(a.value)");
    repo.add("leaf.py", "def f(x:int)->int: return x");
    repo.add("tool.py", "import importlib\nimport sys\nsys.path.append('vendor')");
    compiler.compile(&repo).unwrap();
    repo.add("leaf.py", "import tool\ndef f(x:int)->int: return x");
    assert!(compiler.compile(&repo).is_err());
    repo.add("leaf.py", "def f(x:int)->int: return x");
    repo.add("tool.py", "from ..outside import x");
    assert!(compiler.compile(&repo).is_err());
    repo.add("tool.py", "# /// script\n# dependencies=['missing']\n# ///");
    assert!(compiler.compile(&repo).is_err());
    repo.add("tool.py", "def invalid(:");
    assert!(compiler.compile(&repo).is_err());
}

#[test]
fn unchanged_pipeline_syntax_still_checks_every_file_and_recomputes_names() -> Result<()> {
    let mut repo = Counted::default();
    let mut frontend = Frontend::new(no_sql);
    repo.repo.add("main.tlane", "import \"other.tlane\" as m let result=m.source");
    repo.repo.add("other.tlane", "let source=[1,2]");
    let initial = frontend.compile(&repo)?;
    assert_eq!(frontend.cache.parses.len(), 2);
    let warm = frontend.compile(&repo)?;
    assert_eq!(initial.names.definitions, warm.names.definitions);
    assert!(frontend.cache.parses.is_empty(), "reparsed unchanged modules");
    assert_eq!(repo.listings.get(), 2);
    assert_eq!(*repo.reads.borrow(), Map::from([("main.tlane".into(), 2), ("other.tlane".into(), 2)]));

    repo.repo.add("other.tlane", "let hidden=[1,2]");
    assert!(frontend.compile(&repo).is_err());
    assert_eq!(frontend.cache.parses, Map::from([("other.tlane".into(), 1)]));
    repo.repo.add("other.tlane", "// new offset\nlet source=[2,1]");
    let changed = frontend.compile(&repo)?;
    assert_eq!(frontend.cache.parses, Map::from([("other.tlane".into(), 1)]));
    let clean = Frontend::new(no_sql).compile(&repo)?;
    assert_eq!(changed.names.definitions, clean.names.definitions);
    let name = "main.tlane:result";
    assert_eq!(changed.names.tables[name].row, clean.names.tables[name].row);
    assert_ne!(changed.names.tables[name].row, initial.names.tables[name].row);
    repo.repo.0.remove("other.tlane");
    assert!(frontend.compile(&repo).is_err());
    repo.repo.add("other.tlane", "let source=[1,2]");
    let restored = frontend.compile(&repo)?;
    assert_eq!(frontend.cache.parses, Map::from([("other.tlane".into(), 1)]));
    assert_eq!(restored.names.tables[name].row, initial.names.tables[name].row);
    Ok(())
}

#[test]
fn oversized_pipeline_syntax_is_disposable() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("large.tlane", format!("let rows=[1,2]\n//{}", "x".repeat(1 << 20)));
    let mut frontend = Frontend::new(no_sql);
    frontend.compile(&repo)?;
    frontend.compile(&repo)?;
    assert_eq!(frontend.cache.parses, Map::from([("large.tlane".into(), 1)]));
    Ok(())
}

/// A repository that cannot read one of its files, or that is withdrawn at the end.
struct Failing {
    repo: InMemoryVfs,
    unread: Option<&'static str>,
    current: Cell<usize>,
}
impl Vfs for Failing {
    fn paths(&self) -> Vec<String> {
        self.repo.paths()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        // Git reports its failures with the kind of an error in the code.
        if self.unread == Some(path) { Err(tl_core::invalid("git failed")) } else { self.repo.read(path) }
    }
    fn ensure_current(&self) -> Result<()> {
        let left = self.current.get().checked_sub(1).ok_or_else(|| tl_core::invalid("withdrawn"))?;
        self.current.set(left);
        Ok(())
    }
}

#[test]
fn a_failed_read_or_a_withdrawn_snapshot_is_no_finding() {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "from \"ops.py\" import f\nlet a = [1]\nlet b = f(a.value)\n");
    repo.add("ops.py", "def f(x: int) -> int:\n    return x\n");
    let mut fs = Failing { repo, unread: None, current: Cell::new(usize::MAX) };
    let check = |fs: &Failing| {
        let sources = tl_leaf::Sources::new(fs)?;
        let first = Frontend::new(no_sql).check_in(&sources, &mut |_| {});
        // Asking again over the same files is the same check.
        let again = Frontend::new(no_sql).check_in(&sources, &mut |_| {});
        assert_eq!(first.is_ok(), again.is_ok());
        first.map(|check| check.compilation.is_some())
    };
    assert!(check(&fs).unwrap());
    for path in ["main.tlane", "ops.py"] {
        fs.unread = Some(path);
        assert!(check(&fs).unwrap_err().to_string().contains("git failed"), "{path}");
        assert!(Frontend::new(no_sql).check(&fs).is_err(), "{path}");
    }
    fs.unread = None;
    fs.repo.add("ops.py", "def f(:\n");
    assert!(!check(&fs).unwrap(), "an error in the code is one");
    fs.repo.add("ops.py", "def f(x: int) -> int:\n    return x\n");

    // Withdrawn just before the result.
    let sources = tl_leaf::Sources::new(&fs).unwrap();
    let before = fs.current.get();
    Frontend::new(no_sql).check_in(&sources, &mut |_| {}).unwrap();
    let checks = before - fs.current.get();
    let sources = tl_leaf::Sources::new(&fs).unwrap();
    fs.current.set(checks - 1);
    assert!(Frontend::new(no_sql).check_in(&sources, &mut |_| {}).is_err());
}
