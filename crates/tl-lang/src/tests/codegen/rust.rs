use super::{LIB, RUST, fixtures};
use crate::{Frontend, generate, leaf::Annotation, tests::inspect};
use tl_graph::TypeSpec;
use tl_source::InMemoryVfs;

#[test]
fn concrete_rust_paths_preserve_scalar_and_collection_types() {
    use Annotation::{Cell, Iterator, List};
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, Nullable, Str, Tensor};
    let mut repo = InMemoryVfs::default();
    for (ty, expected) in [
        ("i64", Cell(Int)),
        ("String", Cell(Str)),
        ("::std::string::String", Cell(Str)),
        ("alloc::string::String", Cell(Str)),
        ("&str", Cell(Str)),
        ("core::primitive::i64", Cell(Int)),
        ("::std::primitive::f64", Cell(Float)),
        ("::rs_worker::Blob", Cell(Blob)),
        ("Option<i64>", Cell(Nullable(Box::new(Int)))),
        ("std::option::Option<core::primitive::bool>", Cell(Nullable(Box::new(Bool)))),
        ("core::option::Option<::std::string::String>", Cell(Nullable(Box::new(Str)))),
        ("&[u8]", Cell(Bytes)),
        ("Vec<u8>", Cell(Bytes)),
        ("alloc::vec::Vec<::core::primitive::u8>", Cell(Bytes)),
        ("::std::vec::Vec<::core::primitive::f32>", Cell(Tensor(vec!["f32".into()]))),
        ("std::vec::Vec<std::primitive::i64>", List(Box::new(Cell(Int)))),
    ] {
        repo.add(LIB, format!("extern crate alloc; pub fn copy(x: {ty}) -> {ty} {{ x }}"));
        let signature = inspect(&repo, LIB, "copy").unwrap_or_else(|e| panic!("{ty}: {e}"));
        assert_eq!(signature.params[0].ty, expected, "{ty}");
        assert_eq!(signature.output, expected, "{ty}");
    }
    for path in ["Iterator", "core::iter::Iterator", "::std::iter::Iterator"] {
        repo.add(
            LIB,
            format!("pub fn rows() -> impl {path}<Item=std::primitive::i64> {{ std::iter::once(7) }}"),
        );
        let signature = inspect(&repo, LIB, "rows").unwrap();
        assert_eq!(signature.output, Iterator(Box::new(Cell(Int))), "{path}");
    }
}

#[test]
fn unresolved_rust_paths_and_type_macros_cannot_borrow_builtin_meanings() {
    let mut repo = InMemoryVfs::default();
    let mut accepted = Vec::new();
    for ty in [
        "missing::String",
        "missing::i64",
        "missing::Blob",
        "missing::primitive::bool",
        "std::option::String",
        "std::primitive::Blob",
        "foreign::Vec<u8>",
        "Vec<foreign::u8>",
        "Vec<foreign::f32>",
        "missing::Option<f64>",
        "Option<missing::i64>",
        "missing::Tensor",
        "Tensor<unknown!()>",
        "DateTime<unknown!()>",
        "Timestamp<unknown!()>",
        "Ty::<unknown!()>::String",
        "<X as T>::Blob",
        "impl foreign::Iterator<Item=i64>",
        "impl Iterator<Item=missing::i64>",
        "impl Iterator<Item=unknown!()>",
    ] {
        repo.add(LIB, format!("pub fn bad(x: {ty}) -> i64 {{ 1 }}"));
        if inspect(&repo, LIB, "bad").is_ok() {
            accepted.push(ty);
        }
    }
    assert!(accepted.is_empty(), "unresolved signatures accepted: {accepted:?}");
}

#[test]
fn rust_signature_uses_explicit_imports_and_bounds() {
    use Annotation::{Cell, Iterator, List};
    use TypeSpec::{Int, Timestamp};
    let mut repo = InMemoryVfs::default();
    repo.add(
        LIB,
        "use std::vec::Vec as Values;
         pub fn copy(x: Values<i64>)->Values<i64> { x }
         pub fn ticks()->impl std::iter::Iterator<Item=i64> + Send { std::iter::once(7) }
         pub fn at(t: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> { t }",
    );
    let copy = inspect(&repo, LIB, "copy").unwrap();
    assert_eq!(copy.params[0].ty, List(Box::new(Cell(Int))));
    assert_eq!(copy.output, copy.params[0].ty);
    let ticks = inspect(&repo, LIB, "ticks").unwrap();
    assert_eq!(ticks.output, Iterator(Box::new(Cell(Int))));
    let at = inspect(&repo, LIB, "at").unwrap();
    assert_eq!(at.params[0].ty, Cell(Timestamp));
    assert_eq!(at.output, Cell(Timestamp));
}

#[test]
fn rust_imports_cannot_rebind_builtin_types_silently() {
    let mut repo = InMemoryVfs::default();
    for prelude in ["use missing::String;", "type String=i64;", "use missing::Other as String;"] {
        repo.add(LIB, format!("{prelude} pub fn copy(x:String)->String {{x}}"));
        assert!(inspect(&repo, LIB, "copy").is_err(), "accepted {prelude}");
    }
}

#[test]
fn only_the_generated_types_module_can_qualify_a_rust_record() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "pipeline.tlane",
        format!(r#"type Row {{ id:int }} from "{LIB}" import copy external rows:Row let out=copy(rows)"#),
    );
    for prefix in ["types", "self::types", "crate::types", "missing::types", "::types"] {
        repo.add(LIB, format!("mod types; pub fn copy(x: {prefix}::Row) -> types::Row {{ x }}"));
        for (path, text) in generate(&repo).unwrap() {
            repo.add(&path, text);
        }
        let checked = Frontend::new(fixtures::no_sql).compile(&repo);
        if matches!(prefix, "missing::types" | "::types") {
            assert!(checked.is_err(), "resolved unrelated Rust module {prefix}");
        } else {
            let c = checked.unwrap_or_else(|e| panic!("{prefix}: {e}"));
            assert_eq!(c.names.tables["pipeline.tlane:out"].schema[0].name, "id");
        }
    }
}

#[test]
fn missing_derive_cannot_masquerade_as_generated_rust_record() {
    let mut repo = InMemoryVfs::default();
    repo.add(LIB, "mod types; use types::Row; pub fn copy(x: Row) -> Row { x }");
    repo.add(RUST, "#[derive(missing::Record)] pub struct Row { pub id: i64 }");
    assert!(inspect(&repo, LIB, "copy").is_err(), "accepted an unresolved Record derive");
}

#[test]
fn generated_rust_module_renames_are_local_to_their_module() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "pipeline.tlane",
        format!(
            r#"
          type Row {{ id:int }} type Other {{ count:int }} type Unused {{ value:str }}
          from "{LIB}" import copy external rows:Row let out=copy(rows)"#
        ),
    );
    repo.add(
        LIB,
        "mod types; mod zzz;
         mod nested { pub mod types { pub struct Other; } }
         pub fn copy(x:schema::Row) -> schema::Row {
            let _ = nested::types::Other; x
         }
         use crate::types as schema;",
    );
    repo.add(
        "calculator/src/zzz.rs",
        "mod schema { pub struct Unused; }
         pub fn local() -> schema::Unused { schema::Unused }",
    );
    let generated = generate(&repo).unwrap();
    let rust = generated.get(RUST).expect("missing generated types for schema::Row");
    assert!(rust.contains("struct Row"), "{rust}");
    assert!(!rust.contains("struct Other"), "{rust}");
    assert!(!rust.contains("struct Unused"), "{rust}");
    for (path, text) in generated {
        repo.add(&path, text);
    }
    let checked = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    assert_eq!(checked.names.tables["pipeline.tlane:out"].schema[0].name, "id");
}

#[test]
fn raw_rust_operation_and_parameter_names_use_their_logical_spelling() {
    let mut repo = InMemoryVfs::default();
    repo.add(LIB, "pub fn r#match(r#pub:i64)->i64 { r#pub }");
    repo.add(
        "pipeline.tlane",
        format!(r#"from "{LIB}" import match let rows=[1,2] let out=match(pub=rows)"#),
    );
    let got = inspect(&repo, LIB, "match").unwrap();
    assert_eq!(got.params[0].name, "pub");
    let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    assert_eq!(c.names.tables["pipeline.tlane:out"].schema[0].ty, TypeSpec::Int);
}

#[test]
fn rust_half_cells_require_a_resolved_sdk_scalar() {
    let mut repo = InMemoryVfs::default();
    for (imports, scalar) in [
        ("", "rs_worker::f16"),
        ("", "::rs_worker::f16"),
        ("use rs_worker::f16 as Half;", "Half"),
        ("use rs_worker::f16;", "f16"),
    ] {
        repo.add(LIB, format!("{imports} pub fn copy(x: Vec<{scalar}>) -> Vec<{scalar}> {{ x }}"));
        let signature = inspect(&repo, LIB, "copy").unwrap_or_else(|e| panic!("{scalar}: {e}"));
        let expected = Annotation::Cell(TypeSpec::Tensor(vec!["f16".into()]));
        assert_eq!(signature.params[0].ty, expected);
        assert_eq!(signature.output, expected);
    }
    for scalar in ["f16", "std::primitive::f16", "unknown::f16"] {
        repo.add(LIB, format!("pub fn bad(x: Vec<{scalar}>) -> i64 {{ 1 }}"));
        assert!(inspect(&repo, LIB, "bad").is_err(), "accepted {scalar}");
    }
}

#[test]
fn rust_sdk_and_chrono_types_need_resolved_paths() {
    let mut repo = InMemoryVfs::default();
    let mut accepted = Vec::new();
    for ty in [
        "Blob",
        "Timestamp",
        "Tensor",
        "Tensor<f32>",
        "DateTime<chrono::Utc>",
        "chrono::DateTime<Utc>",
        "chrono::DateTime",
        "chrono::DateTime<chrono::Local>",
    ] {
        repo.add(LIB, format!("pub fn bad(x: {ty}) -> i64 {{ 1 }}"));
        if inspect(&repo, LIB, "bad").is_ok() {
            accepted.push(ty);
        }
    }
    assert!(accepted.is_empty(), "unresolved SDK or chrono types accepted: {accepted:?}");
}

#[test]
fn known_sdk_and_chrono_globs_and_import_aliases_supply_types() {
    use Annotation::Cell;
    use TypeSpec::{Blob, Tensor, Timestamp};
    let mut repo = InMemoryVfs::default();
    for (imports, scalar, expected) in [
        ("use rs_worker::*;", "Tensor<f16>", Tensor(vec!["f16".into()])),
        ("use ::rs_worker::Blob as File;", "File", Blob),
        ("use rs_worker as sdk;", "sdk::Timestamp", Timestamp),
        ("use chrono::{DateTime as When, Utc as Zone};", "When<Zone>", Timestamp),
        ("use chrono::prelude::*;", "DateTime<Utc>", Timestamp),
        ("use rs_worker::chrono::{DateTime, Utc};", "DateTime<Utc>", Timestamp),
    ] {
        repo.add(LIB, format!("{imports} pub fn copy(x:{scalar})->{scalar} {{ x }}"));
        let signature = inspect(&repo, LIB, "copy").unwrap_or_else(|e| panic!("{imports} {scalar}: {e}"));
        assert_eq!(signature.params[0].ty, Cell(expected.clone()));
        assert_eq!(signature.output, Cell(expected));
    }
}

fn record(source: &str) -> tl_core::Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(LIB, "mod types; use types::Row; pub fn copy(x:Row)->Row { x }");
    repo.add(RUST, source);
    inspect(&repo, LIB, "copy").map(|_| ())
}

#[test]
fn unverified_records_require_a_concrete_named_struct_and_sdk_derive() {
    let mut accepted = Vec::new();
    for source in [
        "#[derive(Record)] pub struct Row { pub id:i64 }",
        "#[derive(rs_worker::Record)] pub struct Row;",
        "#[derive(rs_worker::Record)] pub struct Row {}",
        "#[derive(rs_worker::Record)] pub struct Row(pub i64);",
        "#[derive(rs_worker::Record)] pub struct Row<'a> { pub label: &'a str }",
        "type String=i64; #[derive(rs_worker::Record)] pub struct Row { pub label:String }",
        "use missing::Blob; #[derive(rs_worker::Record)] pub struct Row { pub payload:Blob }",
    ] {
        if record(source).is_ok() {
            accepted.push(source);
        }
    }
    assert!(accepted.is_empty(), "unverified Record shapes accepted: {accepted:?}");
}

#[test]
fn unverified_records_resolve_field_aliases_in_the_declaring_module() {
    record(
        "use rs_worker::{Record as Fields, Blob as Payload};
            use chrono::{DateTime as When, Utc as Zone};
            #[derive(Fields)] pub struct Row { pub data:Payload, pub time:When<Zone> }",
    )
    .expect("record field aliases");
}

#[test]
fn absolute_external_types_import_is_not_the_local_types_module() {
    let mut repo = InMemoryVfs::default();
    repo.add(LIB, "mod types; use ::types::Row; pub fn copy(x:Row)->Row { x }");
    repo.add(RUST, "#[derive(::rs_worker::Record)] pub struct Row {pub id:i64}");
    assert!(inspect(&repo, LIB, "copy").is_err(), "external ::types import resolved as local");
}

#[test]
fn rust_module_aliases_follow_forward_imports_and_globs() {
    let mut repo = InMemoryVfs::default();
    for imports in [
        "use sdk::Blob as File; use rs_worker as sdk;",
        "use rs_worker as sdk; use sdk::*; use Blob as File;",
        "use sdk as worker; use worker::Blob as File; use ::rs_worker as sdk;",
    ] {
        repo.add(LIB, format!("{imports} pub fn copy(x:File)->File {{ x }}"));
        let sig = inspect(&repo, LIB, "copy").unwrap_or_else(|e| panic!("module alias {imports}: {e}"));
        assert_eq!(sig.output, Annotation::Cell(TypeSpec::Blob));
    }
}

#[test]
fn local_module_cannot_impersonate_the_worker_sdk() {
    let mut repo = InMemoryVfs::default();
    for (imports, valid) in [
        ("use rs_worker::Blob;", false),
        ("use rs_worker::*;", false),
        ("use rs_worker::Blob as Blob;", false),
        ("use ::rs_worker::Blob;", true),
    ] {
        repo.add(
            LIB,
            format!("mod rs_worker {{ pub struct Blob; }} {imports} pub fn copy(x:Blob)->Blob {{ x }}"),
        );
        assert_eq!(inspect(&repo, LIB, "copy").is_ok(), valid, "worker shadow via {imports}");
    }
}

#[test]
fn public_type_reexports_in_child_modules_are_visible_to_signatures() {
    let mut repo = InMemoryVfs::default();
    for (source, handle) in [
        ("mod api { pub use rs_worker::Blob as Handle; } use api::Handle;", "Handle"),
        ("mod api; use api::Handle;", "Handle"),
        ("mod api; use api::*;", "Handle"),
        ("mod api;", "api::Handle"),
    ] {
        repo.add(LIB, format!("{source} pub fn copy(x:{handle})->{handle} {{ x }}"));
        repo.add("calculator/src/api.rs", "pub use rs_worker::Blob as Handle;");
        let sig = inspect(&repo, LIB, "copy").unwrap_or_else(|e| panic!("public re-export {source}: {e}"));
        assert_eq!(sig.output, Annotation::Cell(TypeSpec::Blob));
    }
    repo.add("calculator/src/api.rs", "use rs_worker::Blob as Handle;");
    assert!(inspect(&repo, LIB, "copy").is_err(), "private child import escaped");
}

#[test]
fn child_import_visibility_and_aliases_follow_the_child_scope() {
    let mut repo = InMemoryVfs::default();
    repo.add(LIB, "mod api; pub fn copy(x:api::Handle)->api::Handle { x }");
    let mut wrong = vec![];
    for (imports, valid) in [
        ("pub(crate) use rs_worker::Blob as Handle;", true),
        ("pub(super) use rs_worker::Blob as Handle;", true),
        ("pub(self) use rs_worker::Blob as Handle;", false),
        ("use rs_worker as sdk; pub use sdk::Blob as Handle;", true),
        ("mod rs_worker { pub struct Blob; } pub use rs_worker::Blob as Handle;", false),
        ("mod rs_worker { pub struct Blob; } pub use ::rs_worker::Blob as Handle;", true),
    ] {
        repo.add("calculator/src/api.rs", imports);
        if inspect(&repo, LIB, "copy").is_ok() != valid {
            wrong.push(imports);
        }
    }
    assert!(wrong.is_empty(), "wrong child bindings: {wrong:?}");
}

#[test]
fn rust_concrete_type_aliases_resolve_and_cycles_fail() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        LIB,
        "type Field=Option<Handle>; type Handle=File; type File=rs_worker::Blob;
        pub fn copy(x:Field)->Field {x}",
    );
    let sig = inspect(&repo, LIB, "copy").expect("concrete Rust type aliases");
    assert_eq!(sig.output, Annotation::Cell(TypeSpec::Nullable(Box::new(TypeSpec::Blob))));
    for alias in ["Field", "Option<Field>", "missing::Blob"] {
        repo.add(LIB, format!("type Field={alias}; pub fn copy(x:Field)->Field {{ x }}"));
        assert!(inspect(&repo, LIB, "copy").is_err(), "accepted {alias}");
    }
}

#[test]
fn standalone_rust_crate_roots_load_sibling_modules() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.rs", "mod helper; pub fn project(x:i64)->i64 { helper::apply(x) }");
    repo.add("helper.rs", "pub fn apply(x:i64)->i64 { x+1 }");
    let before = inspect(&repo, "ops.rs", "project").expect("standalone sibling");
    repo.add("helper.rs", "pub fn apply(x:i64)->i64 { x+2 }");
    let after = inspect(&repo, "ops.rs", "project").unwrap();
    assert_ne!(before.hash, after.hash);
}
