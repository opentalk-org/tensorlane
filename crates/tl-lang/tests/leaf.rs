use tl_core::*;
use tl_lang::leaf::{inspect, validate_sources};

fn vfs(files: &[(&str, &str)]) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    for (name, src) in files {
        repo.add(name, *src);
    }
    repo
}

#[test]
fn showcase_signatures() {
    let repo = vfs(&[
        ("ops/train.py", include_str!("../../../docs/example/ops/train.py")),
        ("ops/_types.py", include_str!("../../../docs/example/ops/_types.py")),
        ("ops/dsp/src/lib.rs", include_str!("../../../docs/example/ops/dsp/src/lib.rs")),
        ("ops/dsp/src/types.rs", include_str!("../../../docs/example/ops/dsp/src/types.rs")),
        ("ops/dsp/Cargo.toml", include_str!("../../../docs/example/ops/dsp/Cargo.toml")),
    ]);
    validate_sources(&repo).unwrap();
    let embed = inspect(&repo, "ops/train.py", "EmbedModel").unwrap();
    assert_eq!(embed.runtime, Runtime::Python);
    assert_eq!(embed.params[0].name, "text");
    assert!(embed.constructor.unwrap()[1].default);
    assert_eq!(embed.returns, [TypeSpec::List(Box::new(TypeSpec::Float))]);
    let train = inspect(&repo, "ops/train.py", "TrainOp").unwrap();
    assert!(train.yields && train.params[0].stream);
    assert_eq!(
        train.returns,
        [TypeSpec::Named("MetricRecord".into()), TypeSpec::Named("CheckpointRecord".into())]
    );
    assert_eq!(
        inspect(&repo, "ops/train.py", "transcribe").unwrap().returns,
        [TypeSpec::Str, TypeSpec::Float]
    );
    let vad = inspect(&repo, "ops/dsp/src/lib.rs", "vad_segment").unwrap();
    assert!(vad.yields);
    assert_eq!(vad.returns, [TypeSpec::Named("AudioClip".into())]);
    assert_eq!(vad.params[0].ty, TypeSpec::Blob);
    let resample = inspect(&repo, "ops/dsp/src/lib.rs", "resample").unwrap();
    assert!(!resample.yields);
    assert_eq!(resample.returns, [TypeSpec::Bytes]);
    assert_eq!(resample.params[0].ty, TypeSpec::Bytes);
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
        "def f(x:dict[str,Any])->int: return 1",
        "def f(x:list[list[int]])->int: return 1",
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
        "pub fn f(x:Vec<Vec<i64>>)->i64 {1}",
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
    assert_eq!(inspect(&repo, "pkg:my_lib.ops", "f").unwrap().returns, [TypeSpec::Float]);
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
    assert_eq!(s.returns, [TypeSpec::Named("A".into()), TypeSpec::Named("B".into())]);
    for name in ["Event", "Invalid"] {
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
        let src = format!("from typing import AsyncGenerator, AsyncIterator\nasync def f(x:int)->{body}\n");
        inspect(&vfs(&[("op.py", &src)]), "op.py", "f")
    };
    let stream = inspect_async("AsyncGenerator[int,None]: yield x").unwrap();
    assert!(stream.yields);
    assert_eq!(stream.returns, [TypeSpec::Int]);
    assert!(inspect_async("AsyncIterator[int]: yield x").unwrap().yields);
    assert_ne!(stream.hash, inspect_async("AsyncGenerator[int,None]: yield x+1").unwrap().hash);
    assert!(!inspect_async("int: return x").unwrap().yields);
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
