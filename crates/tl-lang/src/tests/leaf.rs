use crate::leaf::Annotation::{Cell, Iterator as Stream, Union};
use crate::leaf::{inspect, validate_sources};
use tl_graph::TypeSpec;
use tl_source::InMemoryVfs;

mod boundary;
mod includes;

fn vfs(files: &[(&str, &str)]) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    for (name, src) in files {
        repo.add(name, *src);
    }
    repo
}

#[test]
fn signature_shapes() {
    let repo = vfs(&[(
        "ops.py",
        "class Encoder:\n    def __init__(self, mode: str = 'fast'): ...\n    def __call__(self, texts: list[str]) -> list[float]: ...\ndef pair(x: int) -> tuple[str, float]: ...",
    )]);
    let encoder = inspect(&repo, "ops.py", "Encoder").unwrap();
    assert!(encoder.constructor.unwrap()[0].default);
    assert_eq!(encoder.params[0].name, "texts");
    assert_eq!(encoder.output, crate::leaf::Annotation::List(Box::new(Cell(TypeSpec::Float))));
    assert_eq!(
        inspect(&repo, "ops.py", "pair").unwrap().output,
        crate::leaf::Annotation::Tuple(vec![Cell(TypeSpec::Str), Cell(TypeSpec::Float)])
    );
}

#[test]
fn ast_reachability_and_binding() {
    let mut repo = vfs(&[
        (
            "ops/a.py",
            "from .b import helper\ndef sibling(): return 1\ndef f(x:int)->int: return g(x)\ndef g(x): return helper(x)",
        ),
        ("ops/b.py", "from .c import c\ndef helper(x): return c(x)"),
        ("ops/c.py", "def c(x):return x + 1"),
        ("uv.lock", "version=1"),
    ]);
    let hash = |r: &InMemoryVfs| inspect(r, "ops/a.py", "f").unwrap().hash;
    let original = hash(&repo);
    repo.add("ops/a.py","from .b import helper\ndef sibling(): return 2\ndef f( x: int ) -> int:\n   return g(x) # changed\ndef g(x): return helper(x)");
    assert_eq!(original, hash(&repo));
    repo.add("ops/c.py", "def c(x):return x + 2");
    let changed = hash(&repo);
    assert_ne!(original, changed);
    repo.add("uv.lock", "version=2");
    let locked = hash(&repo);
    assert_ne!(locked, changed);
    repo.add("ops/c.py", "# /// script\n# requires-python = '>=3.13'\n# ///\ndef c(x):return x + 2");
    assert_ne!(locked, hash(&repo));
}

#[test]
fn rust_full_crate_identity() {
    let mut repo = vfs(&[
        ("crate/src/lib.rs", "pub fn f(x:&str)->String{ x.to_string() }"),
        ("crate/Cargo.toml", "[package]\nname='foo'"),
        ("crate/build.rs", "fn main(){}"),
        ("crate/src/sibling.rs", "pub struct X;"),
        ("Cargo.lock", "version=3"),
    ]);
    let hash = |r: &InMemoryVfs| inspect(r, "crate/src/lib.rs", "f").unwrap().hash;
    let mut last = hash(&repo);
    repo.add("crate/src/lib.rs", "// docs\npub fn f(x: &str) -> String {x.to_string()}");
    assert_eq!(last, hash(&repo));
    for (name, text) in [
        ("crate/src/sibling.rs", "pub struct Y;"),
        ("crate/build.rs", "fn main(){println!(\"cargo::rerun-if-changed=foo\");}"),
        ("Cargo.lock", "version=4"),
        ("crate/Cargo.toml", "[package]\nname='foo'\n[features]\ndefault=[]"),
    ] {
        repo.add(name, text);
        let next = hash(&repo);
        assert_ne!(last, next, "{name}");
        last = next;
    }
}

#[test]
fn disallow_dynamic_or_external_imports() {
    for helper in [
        "import sys as s\ns.path.append('/tmp')",
        "from sys import path",
        "import importlib as x",
        "from ...other import read",
        "from .ignored import read",
        "from ops.ignored import read",
        "def dynamic(): return __import__('os')",
    ] {
        let repo = vfs(&[
            ("ops/main.py", "from .helper import read\ndef f()->int: return read()"),
            ("ops/helper.py", helper),
        ]);
        assert!(inspect(&repo, "ops/main.py", "f").is_err(), "{helper}");
    }
    for (file, text) in [
        ("Cargo.toml", "[dependencies]\nx={path='../outside'}"),
        ("pyproject.toml", "[tool.uv.sources]\nx={path='../outside'}"),
        ("uv.lock", "[[package]]\nsource={url='file:///tmp/x'}"),
        ("build.rs", "const A:&str=include_str!(\"/etc/passwd\");"),
        ("build.rs", "fn main(){println!(\"{}\",include_str!(\"/etc/passwd\"));}"),
        ("src/lib.rs", "#[cfg_attr(unix,path=\"../../escape.rs\")] mod p {}"),
        ("src/lib.rs", "#[path=\"../../escape.rs\"] mod p;"),
        ("src/lib.rs", "include!(concat!(\"foo\", \"bar\"));"),
        ("src/lib.rs", "const X:&[u8]=include_bytes!(\"../x\");"),
    ] {
        assert!(validate_sources(&vfs(&[(file, text)])).is_err(), "{file}: {text}");
    }
}

#[test]
fn signature_errors() {
    for src in [
        "def f(x)->int: return 1",
        "def f(x:int): return 1",
        "def f(*args:int)->int: return 1",
        "def f(**kwargs:int)->int: return 1",
        "def f(x:dict)->int: return 1",
        "def f(x:dict[str,int])->int: return 1",
        "def f(x:dict[str,Any])->int: return 1",
        "def f(x:list[list[list[int]]])->int: return 1",
        "def f(x:Any)->int: return 1",
        "def f(x:Optional[Optional[int]])->int: return 1",
        "def f(x:UnresolvedRecord)->int: return 1",
        "def f(x:int|str)->int: return 1",
        "def f(x:int)->int|str: return 1",
        "class Row(TypedDict,total=False): pass\ndef f()->int: return 1",
    ] {
        assert!(inspect(&vfs(&[("op.py", src)]), "op.py", "f").is_err(), "{src}");
    }
    for src in [
        "pub fn f(){}",
        "fn f()->i64{1}",
        "type Row=i64; pub fn f(x:Row)->i64 {x}",
        "pub fn f(x:Vec<Vec<Vec<i64>>>)->i64 {1}",
        "pub fn f(x:HashMap<String,f64>)->i64 {1}",
        "pub fn f(x:row!())->i64{1}",
    ] {
        assert!(inspect(&vfs(&[("op.rs", src)]), "op.rs", "f").is_err(), "{src}");
    }
}

#[test]
fn packages_require_pins_and_signatures() {
    let mut repo = vfs(&[("@pkg/my_lib/ops.pyi", "def f(x:bytes)->float: ...")]);
    assert!(inspect(&repo, "pkg:my_lib.ops", "f").is_err());
    repo.add("uv.lock", "[[package]]\nname='my-lib'\nversion='1'");
    assert_eq!(inspect(&repo, "pkg:my_lib.ops", "f").unwrap().output, Cell(TypeSpec::Float));
    assert!(inspect(&repo, "pkg:my_lib.ops", "missing").is_err());
}

#[test]
fn moving_operands_keeps_identity() {
    for (old, new, src) in [
        ("ops/a.py", "moved.py", "def f(x:int)->int: return x*2"),
        ("ops/src/lib.rs", "new/src/lib.rs", "pub fn f(x:i64)->i64 {x*2}"),
    ] {
        let repo = vfs(&[(old, src), (new, src)]);
        assert_eq!(inspect(&repo, old, "f").unwrap().hash, inspect(&repo, new, "f").unwrap().hash);
    }
}

#[test]
fn validate_generated_names_and_aliases() {
    let mut repo = vfs(&[
        (
            "ops/_types.py",
            "from dataclasses import dataclass\n@dataclass\nclass A:\n    x:int\n@dataclass\nclass B:\n    y:int\nEvent=A | B",
        ),
        (
            "ops/main.py",
            "from ops._types import Event\nfrom typing import Iterator\ndef f(x:int)->Iterator[Event]: yield A(x)",
        ),
    ]);
    let s = inspect(&repo, "ops/main.py", "f").unwrap();
    assert_eq!(s.output, Stream(Box::new(Union(vec!["A".into(), "B".into()]))));
    for name in ["Invalid", "Unknown"] {
        repo.add("ops/main.py", format!("from ops._types import {name}\ndef f(x:{name})->int: return 1"));
        assert!(inspect(&repo, "ops/main.py", "f").is_err());
    }
    repo.add("src/lib.rs", "mod types;use types::Fake;pub fn f(x:Fake)->i64{1}");
    repo.add("src/types.rs", "pub struct Fake { pub x: i64 }");
    assert!(inspect(&repo, "src/lib.rs", "f").is_err());
}

#[test]
fn asynchronous_leaf_signatures_and_reached_code_hashes() {
    let inspect_async = |body: &str| {
        let src = format!(
            "from typing import AsyncGenerator, AsyncIterator, Iterator\nasync def f(x:int)->{body}\n"
        );
        inspect(&vfs(&[("op.py", &src)]), "op.py", "f")
    };
    let stream = inspect_async("AsyncGenerator[int,None]: yield x").unwrap();
    assert_eq!(stream.output, Stream(Box::new(Cell(TypeSpec::Int))));
    assert_eq!(inspect_async("AsyncIterator[int]: yield x").unwrap().output, stream.output);
    assert_eq!(inspect_async("Iterator[int]: return iter([x])").unwrap().output, stream.output);
    assert!(inspect_async("Iterator[int]: yield x").is_err());
    assert_ne!(stream.hash, inspect_async("AsyncGenerator[int,None]: yield x+1").unwrap().hash);
    assert_eq!(inspect_async("int: return x").unwrap().output, Cell(TypeSpec::Int));
    assert!(inspect_async("AsyncIterator[dict]: yield x").is_err());
}

#[test]
fn swapped_same_named_helpers_change_identity() {
    for (entry, code, left, right, add, sub) in [
        (
            "main.py",
            "import a.ops.helper as a\nimport b.ops.helper as b\ndef f(x:int)->int: return a.g(x) - b.g(x)",
            "a/ops/helper.py",
            "b/ops/helper.py",
            "def g(x): return x+1",
            "def g(x): return x-1",
        ),
        (
            "lib.rs",
            "#[path=\"a/ops/helper.rs\"] mod a; #[path=\"b/ops/helper.rs\"] mod b; pub fn f(x:i64)->i64 { a::g(x) - b::g(x) }",
            "a/ops/helper.rs",
            "b/ops/helper.rs",
            "pub fn g(x:i64)->i64{x+1}",
            "pub fn g(x:i64)->i64{x-1}",
        ),
    ] {
        let mut repo = vfs(&[(entry, code), (left, add), (right, sub)]);
        let original = inspect(&repo, entry, "f").unwrap().hash;
        repo.add(left, sub);
        repo.add(right, add);
        assert_ne!(original, inspect(&repo, entry, "f").unwrap().hash, "{entry}");
    }
}

#[test]
fn moving_script_with_its_lock_preserves_identity() {
    let op = "# /// script\n# dependencies = ['local-lib']\n# ///\nimport local_lib\ndef f(x: int)->int: return local_lib.add(x)";
    let lock = "version=1\n[[package]]\nname='local-lib'\nversion='1.0'";
    let mut repo = vfs(&[
        ("a/op.py", op),
        ("a/op.py.lock", lock),
        ("@dep/b/other.py", op),
        ("@dep/b/other.py.lock", lock),
    ]);
    let unlocked = op.replace("import local_lib\n", "").replace("local_lib.add(x)", "x");
    repo.add("unlocked.py", unlocked);
    let error = inspect(&repo, "unlocked.py", "f").unwrap_err();
    assert!(error.to_string().contains("script requires a lock"));
    let original = inspect(&repo, "a/op.py", "f").unwrap().hash;
    let moved = |v: &InMemoryVfs| inspect(v, "@dep/b/other.py", "f").unwrap().hash;
    assert_eq!(original, moved(&repo));
    repo.add("@dep/b/other.py.lock", lock.replace("1.0", "1.1"));
    assert_ne!(original, moved(&repo));
}

#[test]
fn configured_python_lock_populates_only_its_package_index() {
    let mut repo = vfs(&[
        ("tl.toml", "[python]\nlockfile='project.lock'"),
        ("project.lock", "version=1\n[[package]]\nname='selected-lib'\nversion='1'"),
        ("uv.lock", "version=1\n[[package]]\nname='ignored-lib'\nversion='1'"),
        ("@pkg/selected_lib/ops.pyi", "def f(x:int)->int: ..."),
        ("@pkg/ignored_lib/ops.pyi", "def f(x:int)->int: ..."),
        ("a.py", "import selected_lib\ndef f(x:int)->int: return selected_lib.add(x)"),
    ]);
    inspect(&repo, "pkg:selected_lib.ops", "f").unwrap();
    inspect(&repo, "a.py", "f").unwrap();
    assert!(inspect(&repo, "pkg:ignored_lib.ops", "f").is_err());
    repo.add("@other/a.py", "import selected_lib\ndef f(x:int)->int: return x");
    assert!(inspect(&repo, "@other/a.py", "f").is_err());
}

#[test]
fn sibling_crates_resolve_from_the_owner_and_invalidate_consumers() {
    let mut repo = vfs(&[
        ("crates/app/Cargo.toml", "[package]\nbuild='../build.rs'\n[dependencies]\nlib={path='../lib'}"),
        ("crates/build.rs", "fn main() {}"),
        ("crates/app/src/lib.rs", "pub fn f(x:i64)->i64 {lib::g(x)}"),
        ("crates/lib/Cargo.toml", "[package]\nname='lib'"),
        ("crates/lib/src/lib.rs", "#[path=\"../code.rs\"] mod code; pub use code::g;"),
        ("crates/lib/code.rs", "pub fn g(x:i64)->i64{x+1}"),
        ("crates/app/tests/basic.rs", "mod support;"),
        ("crates/app/tests/support/mod.rs", "pub fn test_helper() {}"),
    ]);
    validate_sources(&repo).unwrap();
    let hash = |v: &InMemoryVfs| inspect(v, "crates/app/src/lib.rs", "f").unwrap().hash;
    let original = hash(&repo);
    repo.add("crates/build.rs", "fn main() { println!(\"cargo::rustc-cfg=fast\"); }");
    let rebuilt = hash(&repo);
    assert_ne!(original, rebuilt);
    repo.add("crates/lib/code.rs", "pub fn g(x:i64)->i64{x+2}");
    assert_ne!(rebuilt, hash(&repo));
    repo.0.remove("crates/lib/Cargo.toml");
    assert!(inspect(&repo, "crates/app/src/lib.rs", "f").is_err());
    assert!(tl_core::repo_path("crates/app/../lib").is_err());
}

#[test]
fn manifest_paths_stay_in_their_own_repository() {
    for prefix in ["", "@dep/"] {
        for (file, template) in [
            ("Cargo.toml", "[dependencies]\nx={path='REF'}"),
            ("pyproject.toml", "[tool.uv.sources]\nx={path='REF'}"),
            ("uv.lock", "[[package]]\nsource={editable='REF'}"),
            ("op.py", "# /// script\n# [tool.uv.sources]\n# x={path='REF'}\n# ///"),
        ] {
            let path = format!("{prefix}nested/{file}");
            for (relative, valid) in [
                ("../sibling", true),
                ("./../sibling/", true),
                ("../..", false),
                ("../../nested/sibling", false),
                ("../@other/lib", false),
                ("../.git/objects", false),
                ("../.tensorlane/file", false),
                ("/tmp/lib", false),
                ("C:/tmp/lib", false),
            ] {
                let src = template.replace("REF", relative);
                let repo = vfs(&[(&path, &src)]);
                assert_eq!(validate_sources(&repo).is_ok(), valid, "{path}: {src}");
                assert_eq!(crate::package_hash(&repo, &path).is_ok(), valid, "{path}: {src}");
            }
        }
    }
}

#[test]
fn operation_environment_follows_the_entry_and_reaches_helpers() {
    let mut repo = vfs(&[
        ("uv.lock", "version=1\n[[package]]\nname='root-only'\nversion='1'"),
        ("app/pyproject.toml", "[project]\nname='app'"),
        ("app/uv.lock", "version=1\n[[package]]\nname='app-only'\nversion='1'"),
        ("app/ops/main.py", "from ..lib import g\ndef f(x:int)->int: return g(x)"),
        ("app/lib.py", "import app_only\ndef g(x): return app_only.g(x)"),
    ]);
    let hash = |v: &InMemoryVfs| inspect(v, "app/ops/main.py", "f").map(|s| s.hash);
    let initial = hash(&repo).unwrap();
    repo.add("uv.lock", "version=2\n[[package]]\nname='root-only'\nversion='2'");
    assert_eq!(initial, hash(&repo).unwrap());
    repo.add("app/uv.lock", "version=1\n[[package]]\nname='app-only'\nversion='2'");
    assert_ne!(initial, hash(&repo).unwrap());
    repo.add("app/lib.py", "import root_only");
    assert!(hash(&repo).is_err());
    repo.0.remove("app/uv.lock");
    assert!(hash(&repo).is_err());
    repo.add("pyproject.toml", "[tool.uv.workspace]\nmembers=['app']");
    hash(&repo).unwrap();
    repo.add("app/__init__.py", "import importlib");
    assert!(hash(&repo).is_err());
    repo.0.remove("app/__init__.py");
    repo.add("app/lib.py", "import root_only");
    repo.add(
        "app/ops/main.py",
        "# /// script\n# dependencies=['other']\n# ///\nfrom ..lib import g\ndef f(x:int)->int: return g(x)",
    );
    repo.add("app/ops/main.py.lock", "version=1\n[[package]]\nname='other'\nversion='1'");
    assert!(hash(&repo).is_err());
}

#[test]
fn import_names_require_the_mapped_distribution_in_the_active_lock() {
    let mut repo = vfs(&[
        ("pyproject.toml", "[tool.deptry.package_module_name_map]\nimage-lib='image'\nutils=['foo','bar']"),
        ("op.py", "import image, foo, bar\ndef f(x:int)->int: return x"),
        ("uv.lock", "version=1\n[[package]]\nname='utils'\nversion='1'"),
    ]);
    assert!(inspect(&repo, "op.py", "f").is_err());
    repo.add(
        "uv.lock",
        "version=1\n[[package]]\nname='utils'\nversion='1'\n[[package]]\nname='image-lib'\nversion='3'",
    );
    inspect(&repo, "op.py", "f").unwrap();
    repo.add("op.py", "import image_lib\ndef f(x:int)->int: return x");
    assert!(inspect(&repo, "op.py", "f").is_err());
}
