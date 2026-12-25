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

#[test]
fn macros_and_derives_see_what_the_compiler_hands_them() {
    // Regression: a macro inside `format!` was skipped, and a derive counted
    // as code that ignores the documentation of its item.
    let hash = |about: &str, code: &str| {
        let manifest = format!("[package]\nname='foo'\ndescription='{about}'");
        let repo = vfs(&[("src/lib.rs", code), ("Cargo.toml", &manifest), ("Cargo.lock", "version=3")]);
        inspect(&repo, "src/lib.rs", "f").unwrap().hash
    };
    let body = |expr: &str| format!("pub fn f(x: i64) -> String {{ {expr} }}");
    assert_ne!(
        hash("a", &body("format!(\"{} {x}\", base::about!())")),
        hash("b", &body("format!(\"{} {x}\", base::about!())"))
    );
    assert_eq!(
        hash("a", &body("format!(\"{}\", vec![x != 2].len())")),
        hash("b", &body("format!(\"{}\", vec![x != 2].len())"))
    );
    let item = |derive: &str, doc: &str| {
        format!(
            "#[derive({derive})]\nstruct A {{\n    /// {doc}\n    x: i64,\n}}\n{}",
            body("A { x }.text()")
        )
    };
    assert_ne!(hash("a", &item("Clone, base::About", "one")), hash("a", &item("Clone, base::About", "two")));
    assert_eq!(
        hash("a", &item("Clone, serde::Serialize", "one")),
        hash("a", &item("Clone, serde::Serialize", "two"))
    );
}

#[test]
fn test_dependencies_count_only_where_cargo_unifies_their_features() {
    // Regression: Cargo's first resolver builds the library with the features
    // that `[dev-dependencies]` ask for, which no hash covered.
    let hash = |package: &str, tests: &str, kit: &str| {
        let manifest = format!(
            "[package]\nname='foo'\n{package}\n[dependencies]\nhelper={{path='../helper'}}\n[dev-dependencies]\nkit={{path='../kit'}}\n{tests}"
        );
        let kit =
            format!("[package]\nname='kit'\n[dependencies]\nhelper={{path='../helper',features=[{kit}]}}");
        let repo = vfs(&[
            ("ops/Cargo.toml", &manifest),
            ("ops/src/lib.rs", "pub fn f(x: i64) -> i64 { x + helper::rate() }"),
            ("ops/Cargo.lock", "version=3"),
            ("kit/Cargo.toml", &kit),
            ("kit/src/lib.rs", ""),
            ("helper/Cargo.toml", "[package]\nname='helper'\n[features]\nfast=[]"),
            ("helper/src/lib.rs", "pub fn rate() -> i64 { 1 }"),
        ]);
        let hash = inspect(&repo, "ops/src/lib.rs", "f").unwrap().hash;
        let inputs =
            crate::rust_worker(&repo, "ops/src/lib.rs", &tl_core::Set::from(["f".into()])).unwrap().0;
        (hash, inputs)
    };
    let fast = "helper={path='../helper',features=['fast']}";
    for (package, unifies) in [
        ("", true),
        ("edition='2018'", true),
        ("edition='2021'\nresolver='1'", true),
        ("edition='2021'", false),
    ] {
        let plain = hash(package, "", "");
        assert_eq!(plain.0 != hash(package, fast, "").0, unifies, "{package}");
        assert_eq!(plain.0 != hash(package, "", "'fast'").0, unifies, "{package}");
        // Cargo reads the manifest in any case.
        assert!(plain.1.contains_key("kit/Cargo.toml"), "{:?}", plain.1);
    }
}

#[test]
fn documentation_counts_where_an_attribute_macro_reads_it() {
    // Regression: only an attribute on the whole `impl` or `trait` did.
    let hash = |code: &str| {
        let manifest = "[package]\nname='foo'\n[dependencies]\ndescribe='1'";
        let repo = vfs(&[
            ("ops/Cargo.toml", manifest),
            ("ops/src/lib.rs", code),
            (
                "ops/Cargo.lock",
                "version=3\n[[package]]\nname='foo'\nversion='0.0.0'\ndependencies=['describe']\n[[package]]\nname='describe'\nversion='1.0.0'\nsource='registry+https://github.com/rust-lang/crates.io-index'\nchecksum='00'",
            ),
        ]);
        inspect(&repo, "ops/src/lib.rs", "f").unwrap().hash
    };
    let f = "pub fn f(x: i64) -> String { S.text(x) }\npub struct S;\n";
    for (owner, imp) in [("impl S", ""), ("pub trait Text", "impl Text for S {}\n")] {
        for (attribute, counts) in [("#[describe::text]", true), ("#[inline]", false)] {
            let code = |doc: &str| {
                format!(
                    "{f}{owner} {{\n    /// {doc}\n    {attribute}\n    fn text(&self, x: i64) -> String {{ x.to_string() }}\n}}\n{imp}"
                )
            };
            assert_eq!(hash(&code("first")) != hash(&code("second")), counts, "{owner} {attribute}");
        }
    }
}

#[test]
fn the_resolver_of_a_root_package_counts_for_its_members() {
    // Regression: only `[workspace] resolver` did. Cargo's first resolver
    // gives the library the features that build dependencies ask for.
    let hash = |root: &str| {
        let member = "[package]\nname='foo'\n[dependencies]\nhelper={path='../helper'}\n[build-dependencies]\nhelper={path='../helper',features=['fast']}";
        let repo = vfs(&[
            ("Cargo.toml", root),
            ("Cargo.lock", "version=3"),
            ("src/lib.rs", ""),
            ("ops/Cargo.toml", member),
            ("ops/src/lib.rs", "pub fn f(x: i64) -> i64 { x + helper::rate() }"),
            ("helper/Cargo.toml", "[package]\nname='helper'\n[features]\nfast=[]"),
            ("helper/src/lib.rs", "pub fn rate() -> i64 { 1 }"),
        ]);
        inspect(&repo, "ops/src/lib.rs", "f").unwrap().hash
    };
    let root = |package: &str, workspace: &str| {
        hash(&format!(
            "[package]\nname='root'\n{package}\n[workspace]\nmembers=['ops','helper']\n{workspace}"
        ))
    };
    let new = root("edition='2021'", "");
    assert_ne!(new, root("edition='2018'", ""));
    assert_ne!(new, root("edition='2021'\nresolver='1'", ""));
    assert_eq!(new, root("edition='2024'\ndescription='text'", ""));
    // `[workspace] resolver` goes first.
    assert_eq!(root("edition='2018'", "resolver='2'"), root("edition='2021'", "resolver='2'"));
}

#[test]
fn an_unused_test_dependency_in_the_lock_does_not_count() {
    // Regression: the lock lists it among the dependencies of the package.
    let hash = |manifest: &str, dependencies: &str| {
        let manifest = format!("[package]\nname='foo'\nedition='2021'\n[dependencies]\nused='1'\n{manifest}");
        let lock = format!(
            "version=3\n[[package]]\nname='foo'\nversion='0.0.0'\ndependencies=[{dependencies}]\n[[package]]\nname='kit'\nversion='0.0.0'\n[[package]]\nname='used'\nversion='1.0.0'\nsource='registry+https://github.com/rust-lang/crates.io-index'\nchecksum='00'"
        );
        let repo = vfs(&[
            ("ops/Cargo.toml", &manifest),
            ("ops/src/lib.rs", "pub fn f(x: i64) -> i64 { x }"),
            ("ops/Cargo.lock", &lock),
            ("kit/Cargo.toml", "[package]\nname='kit'"),
            ("kit/src/lib.rs", ""),
        ]);
        inspect(&repo, "ops/src/lib.rs", "f").unwrap().hash
    };
    let tests = "[dev-dependencies]\nkit={path='../kit'}";
    assert_eq!(hash("", "'used'"), hash(tests, "'kit','used'"));
}
