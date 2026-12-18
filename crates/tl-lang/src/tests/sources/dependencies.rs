use super::{Counted, Frontend, InMemoryVfs, Result, inspect, no_sql};
use serde_json::json;
use tl_graph::{InputSpec, OpKind};

const CHILD: &str = "@dep/pipeline.tlane";
const NESTED: &str = "@dep/@aux/tables.tlane";
const DATA: &str = "let data:int=jsonl(\"rows.jsonl\")";
const LOCK: &str = "version=1\n[[package]]\nname='helper'\nversion='1'";

fn project(repo: &mut InMemoryVfs, prefix: &str, aliases: &[&str]) {
    let mut manifest = String::new();
    let mut lock = String::new();
    for alias in aliases {
        let entry = format!("[deps.{alias}]\ngit='https://github.com/acme/{alias}'\nrev='v1'\n");
        manifest.push_str(&entry);
        lock.push_str(&entry);
        lock.push_str("sha='0123456789abcdef0123456789abcdef01234567'\n");
    }
    repo.add(&format!("{prefix}tl.toml"), manifest);
    repo.add(&format!("{prefix}tl.lock"), lock);
}

fn fixture() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    project(&mut repo, "", &["dep", "aux"]);
    project(&mut repo, "@dep/", &["aux"]);
    repo.add(
        "main.tlane",
        "import \"@dep/pipeline.tlane\" as d import \"@aux/tables.tlane\" as a let picked=d.rows let other=a.data",
    );
    repo.add(CHILD, "import \"@aux/tables.tlane\" as a let rows=a.data");
    repo.add(NESTED, DATA);
    repo.add("@aux/tables.tlane", DATA);
    repo
}

#[test]
fn nested_imports_and_macro_files_keep_the_defining_repository() -> Result<()> {
    let mut counted = Counted { repo: fixture(), ..Default::default() };
    counted.repo.add(NESTED, format!("{DATA} fn read() {{ return parquet(\"rows.parquet\") }}"));
    counted.repo.add("@aux/tables.tlane", format!("{DATA} fn read() {{ return parquet(\"rows.parquet\") }}"));
    counted.repo.add(CHILD, "import \"@aux/tables.tlane\" as a let rows=a.data let mapped:int=a.read()");
    let compiled = Frontend::new(no_sql).compile(&counted)?;
    let tables = &compiled.names.tables;
    for (name, expected) in [
        ("main.tlane:picked", "@dep/@aux/rows.jsonl"),
        ("main.tlane:other", "@aux/rows.jsonl"),
        ("@dep/pipeline.tlane:mapped", "@dep/@aux/rows.parquet"),
    ] {
        let op = &compiled.graph.nodes[&tables[name].row.node];
        let OpKind::Input(InputSpec::External { uri, .. }) = &op.kind else {
            panic!("expected a file at {name}");
        };
        assert_eq!(uri, expected);
    }
    assert_eq!(counted.listings.get(), 1);
    assert!(counted.reads.borrow().values().all(|count| *count == 1));
    Ok(())
}

#[test]
fn hidden_mounts_cannot_be_opened_via_an_import_or_recursive_glob() -> Result<()> {
    let mut repo = fixture();
    repo.add("main.tlane", "import \"@dep/@aux/tables.tlane\" as inner let rows=inner.data");
    let error = Frontend::new(no_sql).compile(&repo).expect_err("crossed two mounts");
    assert!(error.to_string().contains("direct dependency"), "{error}");
    let glob = glob::Pattern::new("@dep/**/*.tlane").unwrap();
    assert_eq!(crate::index::namespace(&glob, Some("m"), "@dep/data/ok.tlane").as_deref(), Some("m.ok"));
    assert_eq!(crate::index::namespace(&glob, Some("m"), NESTED), None);
    Ok(())
}

#[test]
fn a_sibling_cannot_supply_a_missing_or_stale_child_declaration() {
    let mut repo = fixture();
    repo.0.remove("@dep/tl.toml");
    repo.0.remove("@dep/tl.lock");
    let mut frontend = Frontend::new(no_sql);
    assert!(frontend.compile(&repo).is_err(), "borrowed a declaration from the root");
    project(&mut repo, "@dep/", &["aux"]);
    for (path, text) in [
        ("@dep/tl.lock", "[deps]"),
        ("@dep/tl.toml", "[unknown]"),
        ("@dep/@aux/tl.toml", "[python]\nlockfile='absent.lock'"),
        ("@dep/@aux/tl.lock", "[packages]\n'config.toml'='stale'"),
    ] {
        let mut edited = repo.clone();
        edited.add(path, text);
        edited.add("@dep/@aux/config.toml", "version=1");
        assert!(frontend.compile(&edited).is_err(), "accepted invalid {path}");
    }
}

#[test]
fn project_pins_validate_custom_locks_and_strict_coverage_before_mounting() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("tl.toml", "[python]\nlockfile='custom.lock'");
    repo.add("uv.lock", LOCK);
    assert!(crate::project_pins(&repo, false).is_err(), "borrowed a default lock");
    for invalid in ["version=0", "version='2'", "version=1\npackage=7", "version=1\n[[package]]\nname='x'"] {
        repo.add("custom.lock", invalid);
        assert!(crate::project_pins(&repo, false).is_err(), "accepted {invalid}");
    }
    repo.add("custom.lock", LOCK);
    repo.add("pyproject.toml", "[project]\nname='example'\nversion='1'");
    crate::project_pins(&repo, false)?;
    assert!(crate::project_pins(&repo, true).is_err(), "missed strict package coverage");
    let package = crate::package_hash(&repo, "pyproject.toml")?;
    let lock = crate::package_hash(&repo, "custom.lock")?;
    repo.add("tl.lock", format!("[packages]\n'pyproject.toml'='{package}'\n'custom.lock'='{lock}'"));
    crate::project_pins(&repo, true)?;
    repo.add("custom.lock", "version=2");
    assert!(crate::project_pins(&repo, false).is_err(), "missed stale hash");
    Ok(())
}

#[test]
fn mounted_packages_resolve_their_imports_and_editor_signatures_independently() -> Result<()> {
    let mut repo = fixture();
    let pipeline = "from pkg \"helper\" import read\nlet items=[1,2]\nlet data=read(items)";
    let lock = format!("{LOCK}\n[[package]]\nname='extra'\nversion='1'");
    repo.add(NESTED, pipeline);
    repo.add("@dep/@aux/tl.toml", "[python]\nlockfile='named.lock'");
    repo.add("@dep/@aux/named.lock", lock.as_str());
    repo.add("@dep/@aux/@pkg/helper.pyi", "import extra\ndef read(nested:int)->int: ...");
    repo.add("@dep/@aux/helper.py", "def read(x): return x+1");
    repo.add("@aux/uv.lock", lock.as_str());
    repo.add("@aux/helper.py", "def read(sibling:int)->str: return str(sibling)");
    let initial = Frontend::new(no_sql).compile(&repo)?;
    let id = &initial.names.tables["main.tlane:picked"].row.node;
    let OpKind::Compute { call, .. } = &initial.graph.nodes[id].kind else { panic!("expected a call") };
    assert_eq!(call.file, "@dep/@aux/pkg:helper");
    let params = json!({"position":{"line":2,"character":14}});
    let result = crate::editor_request(&repo, NESTED, "textDocument/signatureHelp", &params, None)?;
    assert_eq!(result["signatures"][0]["label"], "read(nested: int) → int");
    let key = "@dep/@aux/pkg:helper";
    let before = inspect(&repo, key, "read")?.hash;
    repo.add("@aux/helper.py", "def read(sibling:int)->int: return 5");
    assert_eq!(inspect(&repo, key, "read")?.hash, before);
    repo.add("@dep/@aux/helper.py", "def read(x): return x+2");
    assert_ne!(inspect(&repo, key, "read")?.hash, before);
    repo.add("@dep/@aux/named.lock", LOCK);
    assert!(inspect(&repo, key, "read").is_err(), "borrowed a sibling package lock");
    Ok(())
}

#[test]
fn workspaces_stop_at_the_last_dependency_mount() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("@dep/Cargo.toml", "[workspace]\nmembers=['*/*']");
    repo.add("@dep/@aux/lib/Cargo.toml", "[package]\nname='nested'");
    let dir = "@dep/@aux/lib/";
    let sources = crate::leaf::Sources::new(&repo)?;
    assert_eq!(crate::config::workspace(&sources, dir, "Cargo.toml")?, None);
    repo.add("@dep/@aux/Cargo.toml", "[workspace]\nmembers=['lib']");
    let sources = crate::leaf::Sources::new(&repo)?;
    assert_eq!(crate::config::workspace(&sources, dir, "Cargo.toml")?, Some("@dep/@aux/"));
    Ok(())
}
