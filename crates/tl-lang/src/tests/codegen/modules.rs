use tl_core::Result;
use tl_source::InMemoryVfs;
fn validate_sources(vfs: &InMemoryVfs) -> Result<()> {
    let mut first = None;
    tl_leaf::validate_in(&tl_leaf::Sources::new(vfs)?, |_, _, error| {
        first.get_or_insert(error);
    })?;
    first.map_or(Ok(()), Err)
}

fn vfs(files: &[(&str, &str)]) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    for (name, src) in files {
        repo.add(name, *src);
    }
    repo
}

const SCHEMA: &str = r#"
    type Row { id:int }
    type Spare { text:str }
    from "src/lib.rs" import copy
    external rows:Row let result=copy(rows)
"#;
const ENTRY: &str = "mod types; use types::Row; pub fn copy(x:Row)->Row{x}";

#[test]
fn rust_generation_enters_only_declared_modules() -> Result<()> {
    for orphan in ["mod absent;", "use crate::types::*; fn extra(_: Spare) {}"] {
        let mut repo = vfs(&[("schema.tlane", SCHEMA), ("src/lib.rs", ENTRY), ("src/extra.rs", orphan)]);
        let generated = crate::generate(&repo)?;
        let records = &generated["src/types.rs"];
        assert!(records.contains("struct Row") && !records.contains("struct Spare"), "orphan: {records}");
        repo.add("src/types.rs", records.as_str());
        if orphan.starts_with("mod absent") {
            // Generation and validation serve different purposes. All visible
            // source must still be checked even if unreferenced by the leaf.
            let error = validate_sources(&repo).unwrap_err().to_string();
            assert!(error.contains("missing Rust module absent"), "{error}");
        } else {
            repo.add("src/lib.rs", format!("mod extra; {ENTRY}"));
            let reached = crate::generate(&repo)?;
            assert!(reached["src/types.rs"].contains("struct Spare"), "missed declared extra");
        }
    }
    Ok(())
}

#[test]
fn nested_rust_modules_keep_their_declaring_directories() {
    for (header, files) in [
        ("mod api {mod types {use crate::types::Spare;}}", vec![]),
        (r#"#[path=".."] mod api {mod inner;}"#, vec![("inner.rs", "use crate::types::Spare;")]),
        ("mod api {mod inner;}", vec![("src/api/inner.rs", "use crate::types::Spare;")]),
        ("mod api;", vec![("src/api.rs", "mod inner;"), ("src/api/inner.rs", "use crate::types::Spare;")]),
        (
            "mod api;",
            vec![("src/api/mod.rs", "mod inner;"), ("src/api/inner.rs", "use crate::types::Spare;")],
        ),
        (
            r#"mod api {#[path="other.rs"] mod inner;}"#,
            vec![("src/api/other.rs", "use crate::types::Spare;")],
        ),
        (
            r#"#[path="alternate"] mod api {mod inner;}"#,
            vec![("src/alternate/inner.rs", "use crate::types::Spare;")],
        ),
        (
            r#"#[path="alternate/facade.rs"] mod api;"#,
            vec![
                ("src/alternate/facade.rs", "mod inner;"),
                ("src/alternate/inner.rs", "use crate::types::Spare;"),
            ],
        ),
    ] {
        let mut repo = vfs(&files);
        repo.add("schema.tlane", SCHEMA);
        repo.add("src/lib.rs", format!("{header} {ENTRY}"));
        let generated =
            crate::generate(&repo).unwrap_or_else(|e| panic!("unresolved child through {header}: {e}"));
        let records = &generated["src/types.rs"];
        assert!(records.contains("struct Spare"), "missed nested declaration through {header}");
        repo.add("src/types.rs", records.as_str());
        validate_sources(&repo).unwrap_or_else(|e| panic!("unresolved child through {header}: {e}"));
    }
}

#[test]
fn rust_module_aliases_are_distinct_but_cycles_fail() -> Result<()> {
    let mut repo = vfs(&[
        ("schema.tlane", SCHEMA),
        ("src/bridge.rs", "pub use crate::types::*;"),
        (
            "src/lib.rs",
            r#"mod types; #[path="bridge.rs"] mod a; #[path="bridge.rs"] mod b;
          pub fn copy(x:a::Row)->b::Row{x}"#,
        ),
    ]);
    assert!(crate::generate(&repo)?["src/types.rs"].contains("struct Row"));
    for (code, message) in [
        (r#"#[path="lib.rs"] mod again;"#, "cyclic Rust module"),
        (r#"#[path="bridge.rs"] mod again;"#, "cyclic Rust module"),
        (r#"#[path="../../bad.rs"] mod bad;"#, "escapes repository"),
    ] {
        repo.add("src/bridge.rs", code);
        let error = crate::generate(&repo).expect_err(message).to_string();
        assert!(error.contains(message), "expected {message}, got {error}");
    }
    Ok(())
}

#[test]
fn rust_module_locations_must_be_unambiguous() {
    for (declaration, message) in [
        ("mod api;", "ambiguous Rust module api"),
        ("mod api {} mod api {}", "duplicate Rust module api"),
        (r#"#[path="api.rs"] #[path="../../escaped.rs"] mod api;"#, "duplicate #[path]"),
    ] {
        let repo = vfs(&[
            ("schema.tlane", SCHEMA),
            ("src/lib.rs", &format!("{declaration} {ENTRY}")),
            ("src/api.rs", ""),
            ("src/api/mod.rs", ""),
        ]);
        let error = crate::generate(&repo).expect_err(message).to_string();
        assert!(error.contains(message), "expected {message}, got {error}");
    }
}
