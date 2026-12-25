use super::{Counted, Frontend, InMemoryVfs, Result, no_sql};

use tl_graph::{InputSpec, OpKind};

#[path = "../../../tests/fixtures/dependencies.rs"]
mod fixtures;
use fixtures::*;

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
fn workspaces_stop_at_the_last_dependency_mount() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("@dep/Cargo.toml", "[workspace]\nmembers=['*/*']");
    repo.add("@dep/@aux/lib/Cargo.toml", "[package]\nname='nested'");
    let dir = "@dep/@aux/lib/";
    let sources = crate::leaf::Sources::new(&repo)?;
    assert_eq!(tl_leaf::workspace(&sources, dir, "Cargo.toml")?, None);
    repo.add("@dep/@aux/Cargo.toml", "[workspace]\nmembers=['lib']");
    let sources = crate::leaf::Sources::new(&repo)?;
    assert_eq!(tl_leaf::workspace(&sources, dir, "Cargo.toml")?, Some("@dep/@aux/"));
    Ok(())
}
