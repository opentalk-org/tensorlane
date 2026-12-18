use super::{inspect, validate_sources, vfs};
use tl_core::Result;

#[test]
fn aliased_rust_includes_cannot_escape_repository_or_mount() {
    let sources = [
        r#"use std::include_str as payload; const TEXT:&str=payload!("REF");"#,
        r#"use std::{include_bytes as asset}; fn load() { println!("{:?}", asset!("REF")); }"#,
        r#"use core::include as code; code!("REF");"#,
        r#"const TEXT:&str=r#include_str!("REF");"#,
        r#"fn load() { use std::include_bytes as asset; let _ = asset!("REF"); }"#,
        r#"mod helpers; const TEXT:&str=helpers::payload!("REF");"#,
    ];
    let mut accepted = Vec::new();
    for mount in ["", "@dep/"] {
        let entry = format!("{mount}ops/lib.rs");
        let helper = format!("{mount}ops/helpers.rs");
        for source in sources {
            for path in ["../../outside", "../@other/secret", "../.git/config"] {
                let repo = vfs(&[
                    (&entry, &source.replace("REF", path)),
                    (&helper, "pub use std::include_str as payload;"),
                ]);
                if validate_sources(&repo).is_ok() {
                    accepted.push(format!("{entry} {source} {path}"));
                }
            }
        }
    }
    assert!(accepted.is_empty(), "unchecked includes: {accepted:?}");
}

#[test]
fn aliased_include_literals_are_reached_and_rechecked() -> Result<()> {
    let entry = "ops/lib.rs";
    let payload = "assets/label.txt";
    for source in [
        r#"use std::include_str as label; pub fn f() -> String { label!("../assets/label.txt").into() }"#,
        r#"mod helpers; pub fn f() -> String { helpers::payload!("../assets/label.txt").into() }"#,
        r#"pub fn f() -> String { r#include_str!("../assets/label.txt").into() }"#,
    ] {
        let mut repo = vfs(&[
            (entry, source),
            ("ops/helpers.rs", "pub use std::include_str as payload;"),
            (payload, "before"),
        ]);
        let old = inspect(&repo, entry, "f")?.hash;
        repo.add(payload, "after");
        assert_ne!(old, inspect(&repo, entry, "f")?.hash, "{source}");
        repo.0.remove(payload);
        assert!(inspect(&repo, entry, "f").unwrap_err().to_string().contains(payload));
    }
    Ok(())
}

#[test]
fn include_alias_still_requires_a_literal_path() {
    let source = r#"use std::include_bytes as payload; const DATA:&[u8]=payload!(concat!("a","b"));"#;
    let error = validate_sources(&vfs(&[("lib.rs", source)])).unwrap_err();
    assert!(error.to_string().contains("literal"), "{error}");
}

#[test]
fn rust_module_renames_and_globs_cannot_hide_includes() {
    for call in [
        r#"use helpers as h; const A:&str = h::payload!("../../outside");"#,
        r#"use helpers::{self as h}; const A:&str = h::payload!("../../outside");"#,
        r#"use helpers::*; const A:&str = payload!("../../outside");"#,
        r#"fn f() { use self::helpers::*; let _ = payload!("../../outside"); }"#,
        r#"fn f() { use helpers as h; println!("{}",h::payload!("../../outside")); }"#,
    ] {
        let repo = vfs(&[
            ("op/lib.rs", &format!("mod helpers; {call}")),
            ("op/helpers.rs", "pub use std::include_str as payload;"),
        ]);
        assert!(validate_sources(&repo).is_err(), "unchecked module alias {call}");
    }
}

#[test]
fn nested_modules_keep_explicit_parent_imports() -> Result<()> {
    for call in [
        r#"crate::helpers::payload!("../asset")"#,
        r#"super::helpers::payload!("../asset")"#,
        r#"{ use crate::helpers::*; payload!("../asset") }"#,
        r#"{ use super::helpers as h; h::payload!("../asset") }"#,
    ] {
        let source = format!(
            "mod helpers; mod inner {{ pub const A:&str = {call}; }} pub fn f()->String {{inner::A.into()}}"
        );
        let mut repo = vfs(&[
            ("op/lib.rs", &source),
            ("op/helpers.rs", "pub use std::include_str as payload;"),
            ("asset", "before"),
        ]);
        let original = inspect(&repo, "op/lib.rs", "f")?.hash;
        repo.add("asset", "after");
        assert_ne!(original, inspect(&repo, "op/lib.rs", "f")?.hash, "ignored {call}");
    }
    Ok(())
}

#[test]
fn include_literal_allows_a_single_trailing_comma() -> Result<()> {
    let source = r#"use std::include_str as label; pub fn f()->String { label!("data",).into() }"#;
    let mut repo = vfs(&[("lib.rs", source), ("data", "one")]);
    let first = inspect(&repo, "lib.rs", "f")?.hash;
    repo.add("data", "two");
    assert_ne!(first, inspect(&repo, "lib.rs", "f")?.hash);
    repo.add("lib.rs", source.replace("data\",", "data\",\"extra\""));
    assert!(inspect(&repo, "lib.rs", "f").is_err());
    Ok(())
}

#[test]
fn rust_imports_end_at_their_declaring_scope() -> Result<()> {
    let source = r#"mod helpers;
        fn load() { use helpers::*; let _ = payload!("data"); }
        macro_rules! payload { () => { 1 } }
        pub fn f() -> i64 { payload!() }"#;
    let repo =
        vfs(&[("lib.rs", source), ("helpers.rs", "pub use std::include_str as payload;"), ("data", "hello")]);
    inspect(&repo, "lib.rs", "f")?;
    Ok(())
}

#[test]
fn rust_reexports_survive_a_renamed_glob() -> Result<()> {
    for imports in [
        "use helpers as assets; use assets::*;",
        "use helpers as assets; use assets::payload as read; use read as payload;",
    ] {
        let source = format!("mod helpers; {imports} pub fn f()->String {{ payload!(\"asset\").into() }}");
        let mut repo = vfs(&[
            ("op/lib.rs", &source),
            ("op/helpers.rs", "pub use std::include_str as payload;"),
            ("op/asset", "before"),
        ]);
        let original = inspect(&repo, "op/lib.rs", "f")?.hash;
        repo.add("op/asset", "after");
        assert_ne!(original, inspect(&repo, "op/lib.rs", "f")?.hash, "ignored {imports}");
    }
    Ok(())
}

#[test]
fn sibling_rust_modules_cannot_bypass_a_reexported_include() -> Result<()> {
    // consumer.rs is visited before lib.rs during whole-project validation.
    // Its meaning also depends on imports in the containing crate.
    for prefix in ["crate", "super"] {
        let module = format!("pub const A:&str = {prefix}::helpers::payload!(\"../asset\");");
        let mut repo = vfs(&[
            ("op/lib.rs", "mod consumer; mod helpers; pub fn f()->String {consumer::A.into()}"),
            ("op/consumer.rs", &module),
            ("op/helpers.rs", "pub use std::include_str as payload;"),
            ("asset", "before"),
        ]);
        let original = inspect(&repo, "op/lib.rs", "f")?.hash;
        repo.add("asset", "after");
        assert_ne!(original, inspect(&repo, "op/lib.rs", "f")?.hash, "ignored {module}");
        repo.add("op/consumer.rs", module.replace("../asset", "../../outside"));
        assert!(validate_sources(&repo).unwrap_err().to_string().contains("escapes repository"));
    }
    Ok(())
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
