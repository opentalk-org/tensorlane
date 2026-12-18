use super::{LIB, RUST, fixtures};
use crate::{Frontend, generate};
use tl_source::InMemoryVfs;

fn project(source: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "schema.tlane",
        format!(
            r#"type Row {{ id:int }} type Spare {{ text:str }}
           from "{LIB}" import copy external rows:Row let out=copy(rows)"#
        ),
    );
    repo.add(LIB, source);
    repo
}

#[test]
fn rust_record_globs_select_used_names_in_the_declaring_scope() {
    for imports in [
        "use types::*;",
        "use crate::types::*;",
        "use self::types::*;",
        "use types as model; use model::*;",
        "use crate::types as records; use records as model; use model::*;",
        "use crate::types::{self as model, *};",
    ] {
        let mut repo = project(&format!(
            "mod types; {imports} struct Spare; pub fn copy(x:Row)->Row{{let _ = Spare; x}}"
        ));
        let outputs = generate(&repo).unwrap();
        let rust = outputs.get(RUST).unwrap_or_else(|| panic!("no records for {imports}"));
        assert!(rust.contains("struct Row") && !rust.contains("struct Spare"), "{imports}: {rust}");
        for (path, text) in outputs {
            repo.add(&path, text);
        }
        let built =
            Frontend::new(fixtures::no_sql).compile(&repo).unwrap_or_else(|e| panic!("{imports}: {e}"));
        assert_eq!(built.names.tables["schema.tlane:out"].schema[0].name, "id");
    }
}

#[test]
fn rust_glob_cannot_leak_across_module_or_block_boundaries() {
    for imports in [
        "mod other {use crate::types::*; fn read(_:Row) {}}",
        "fn read(){use crate::types::*; let _ = Row{id:1};}",
        "use types::*; struct Row;",
        "use types::*; use other::Row; mod other {pub struct Row;}",
    ] {
        let mut repo =
            project(&format!("mod types; {imports} pub fn copy(x:Row)->types::Row{{types::Row{{id:1}}}}"));
        for (path, text) in generate(&repo).unwrap() {
            repo.add(&path, text);
        }
        assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_err(), "accepted {imports}");
    }
}

#[test]
fn rust_public_reexports_keep_the_record_identity() {
    for imports in [
        "mod api { pub use crate::types::Row; } use api::*;",
        "mod api { pub use crate::types::*; } use api::Row;",
        "mod api { pub use crate::types::*; } use api::*;",
        "mod api { pub use super::types::*; } use api::Row;",
    ] {
        let mut repo = project(&format!("mod types; {imports} pub fn copy(x:Row)->Row{{x}}"));
        let outputs = generate(&repo).unwrap();
        let rust = outputs.get(RUST).unwrap_or_else(|| panic!("no records for {imports}"));
        assert!(rust.contains("struct Row") && !rust.contains("struct Spare"), "{imports}: {rust}");
        for (path, text) in outputs {
            repo.add(&path, text);
        }
        let built =
            Frontend::new(fixtures::no_sql).compile(&repo).unwrap_or_else(|e| panic!("{imports}: {e}"));
        assert_eq!(built.names.tables["schema.tlane:out"].schema[0].name, "id");
    }
}

#[test]
fn external_generated_reexports_respect_local_shadowing() {
    for import in ["use api::Row;", "use api::*;"] {
        let mut repo = project(&format!(
            "mod types; mod api; {import} pub fn copy(x:Row)->Row{{let _ = api::Spare; x}}"
        ));
        repo.add("calculator/src/api.rs", "use super::types as parent; pub use parent::*; pub struct Spare;");
        let outputs = generate(&repo).unwrap();
        let rust = outputs.get(RUST).expect("missing external reexport");
        assert!(rust.contains("struct Row") && !rust.contains("struct Spare"), "{import}: {rust}");
        for (path, text) in outputs {
            repo.add(&path, text);
        }
        Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    }
}

#[test]
fn shadowed_or_private_types_are_not_reexported_through_globs() {
    for shadow in [
        "pub use crate::types::*; pub struct Row;",
        "pub use crate::types::*; struct Row;",
        "mod types { pub struct Row; } pub use types::*;",
        "pub(self) use crate::types::*;",
    ] {
        let mut repo = project(&format!(
            "mod types; mod api {{ {shadow} }} use api::*; pub fn copy(x:Row)->types::Row {{ types::Row{{id:1}} }}"
        ));
        for (path, text) in generate(&repo).unwrap() {
            repo.add(&path, text);
        }
        assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_err(), "accepted {shadow}");
    }
}

fn check_generated_records(repo: &mut InMemoryVfs, spare: bool) {
    let code = generate(repo).unwrap();
    let rust = code.get(RUST).expect("missing reachable Row");
    assert!(rust.contains("struct Row"), "{rust}");
    assert_eq!(rust.contains("struct Spare"), spare, "{rust}");
    for (path, text) in code {
        repo.add(&path, text);
    }
    Frontend::new(fixtures::no_sql).compile(repo).unwrap();
}

#[test]
fn rust_generation_excludes_orphan_source_and_local_namesakes() {
    for imports in [
        "",
        "mod other { mod types {pub struct Spare;} use self::types::Spare; fn read(_:Spare){} }",
        "mod other { mod types {pub struct Spare;} fn read(_:self::types::Spare){} }",
        "mod other { use crate::types::*; struct Spare; fn read(_:Spare){} }",
    ] {
        let mut repo = project(&format!("mod types; use types::Row; {imports} pub fn copy(x:Row)->Row{{x}}"));
        repo.add("calculator/src/orphan.rs", "use crate::types::*; fn read(_:Spare){}");
        check_generated_records(&mut repo, false);
    }
}

#[test]
fn rust_nested_reexports_can_reach_records_via_parents_and_siblings() {
    for (header, ty) in [
        ("mod api {mod inner {pub use crate::types::*;} pub use inner::*;} use api::*;", "Row"),
        (
            "mod api {mod inner {pub use crate::types::*;} pub use inner::Row as Payload;} use api::*;",
            "Payload",
        ),
        ("mod api {pub mod nested {pub use crate::types::*;}} use api::nested::Row;", "Row"),
        (
            "mod api {pub use super::definitions::*;} mod definitions {pub use crate::types::*;} use api::*;",
            "Row",
        ),
        (
            "mod api {pub use crate::definitions::*;} mod definitions {pub use crate::types::*;} use api::*;",
            "Row",
        ),
    ] {
        let mut repo = project(&format!("mod types; {header} pub fn copy(x:{ty})->{ty}{{x}}"));
        check_generated_records(&mut repo, false);
    }
}

#[test]
fn public_child_type_aliases_use_their_own_scope() {
    for declaration in
        ["pub type Payload = crate::types::Row;", "use crate::types::*; pub type Payload = Row;"]
    {
        let mut repo = project(&format!(
            "mod types; mod api {{ {declaration} }} use api::*; pub fn copy(x:Payload)->Payload{{x}}"
        ));
        check_generated_records(&mut repo, false);
    }
}
