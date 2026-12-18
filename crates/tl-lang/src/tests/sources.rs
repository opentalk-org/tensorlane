#[path = "../../tests/fixtures/mod.rs"]
mod fixtures;
use crate::{Frontend, leaf::inspect};
use fixtures::no_sql;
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
