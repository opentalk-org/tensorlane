use super::{PYTHON, fixtures};
use crate::{
    Frontend, generate,
    leaf::{Annotation, inspect},
};
use tl_graph::TypeSpec;
use tl_source::InMemoryVfs;

const LEAF: &str = "ops/copy.py";

#[test]
fn python_annotation_imports_resolve_builtins_paths_and_streams() {
    use Annotation::{Cell, Iterator, List, Tuple};
    use TypeSpec::{Blob, Int, Nullable, Str, Timestamp};
    let mut repo = InMemoryVfs::default();
    repo.add(
        LEAF,
        r#"from builtins import int as Count
from pathlib import Path as File
import datetime as dt
import typing as t
from typing import Optional as Maybe
from collections.abc import Iterator as Stream, AsyncIterator as AsyncStream
import collections.abc
def copy(n: Count, files: t.List[Maybe[File]], now: "dt.datetime") -> Stream[t.Tuple[str, Count]]:
    yield ("value", n)
def items(rows: collections.abc.Iterator[int]) -> int: return sum(rows)
async def later(x: Count) -> AsyncStream[int]: yield x
"#,
    );
    let sig = inspect(&repo, LEAF, "copy").unwrap();
    assert_eq!(sig.params[0].ty, Cell(Int));
    assert_eq!(sig.params[1].ty, List(Box::new(Cell(Nullable(Box::new(Blob))))));
    assert_eq!(sig.params[2].ty, Cell(Timestamp));
    assert_eq!(sig.output, Iterator(Box::new(Tuple(vec![Cell(Str), Cell(Int)]))));
    let items = inspect(&repo, LEAF, "items").unwrap();
    assert_eq!(items.params[0].ty, Iterator(Box::new(Cell(Int))));
    assert_eq!(inspect(&repo, LEAF, "later").unwrap().output, Iterator(Box::new(Cell(Int))));
}

#[test]
fn python_generated_records_accept_module_aliases() {
    for (import, ty) in [
        ("import ops._types", "ops._types.Row"),
        ("from . import _types as schema", "schema.Row"),
        ("import ops._types as schema", "schema.Row"),
        ("from ops._types import Row as Alias", "Alias"),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "pipeline.tlane",
            format!(
                r#"type Row {{ id:int }} from "{LEAF}" import copy external rows:Row let out=copy(rows)"#
            ),
        );
        repo.add(LEAF, format!("{import}\ndef copy(x: {ty}) -> \"{ty}\": return x"));
        for (path, text) in generate(&repo).unwrap() {
            repo.add(&path, text);
        }
        let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap_or_else(|e| panic!("{import}: {e}"));
        assert_eq!(c.names.tables["pipeline.tlane:out"].schema[0].name, "id");
    }
}

#[test]
fn unknown_python_qualifiers_never_inherit_imported_meanings() {
    let mut repo = InMemoryVfs::default();
    repo.add("schema.tlane", "type A { x:int } type B { y:int }");
    for (path, text) in generate(&repo).unwrap() {
        repo.add(&path, text);
    }
    let mut accepted = Vec::new();
    for ty in [
        "missing.int",
        "missing.Path",
        "missing.datetime",
        "missing.Blob",
        "missing.Tensor",
        "missing.A",
        "missing.Either",
        "missing.Iterator[int]",
        "missing.Optional[int]",
        "missing.Union[A, B]",
        "missing.Tuple[int, str]",
        "missing.List[A]",
        "typing.Path",
        "typing.int",
        "pathlib.Iterator[int]",
        "pathlib.int",
        "'missing.Path'",
    ] {
        repo.add(
            LEAF,
            format!("import pathlib, typing\nfrom ._types import A, B\nEither=A|B\ndef copy(x:{ty})->int: return 1"),
        );
        if inspect(&repo, LEAF, "copy").is_ok() {
            accepted.push(ty);
        }
    }
    assert!(accepted.is_empty(), "unresolved annotation paths accepted: {accepted:?}");
}

#[test]
fn unrelated_python_symbols_do_not_become_primitives_or_records() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/helper.py", "class Path: pass\nclass Integer: pass");
    for (prelude, ty) in [
        ("from .helper import Path", "Path"),
        ("from .helper import Integer as int", "int"),
        ("class Path: pass", "Path"),
        ("import datetime", "datetime"),
    ] {
        repo.add(LEAF, format!("{prelude}\ndef copy(x:{ty})->int: return 1"));
        assert!(inspect(&repo, LEAF, "copy").is_err(), "accepted {prelude}");
    }
    repo.add(PYTHON, "@missing.dataclass\nclass Row:\n    id: int");
    repo.add(LEAF, "from ._types import Row\ndef copy(x: Row) -> Row: return x");
    assert!(inspect(&repo, LEAF, "copy").is_err(), "unresolved dataclass decorator");
}

#[test]
fn same_named_python_dataclass_cannot_change_generated_storage_layout() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "pipeline.tlane",
        r#"type Row { id:int }
           from "ops/copy.py" import copy external rows:Row let out=copy(rows)"#,
    );
    let source = |import: &str| format!("{import}\ndef copy(x:Row)->Row: return x");
    let valid = source("from ._types import Row");
    repo.add(LEAF, valid.as_str());
    for (path, body) in generate(&repo).unwrap() {
        repo.add(&path, body);
    }
    let mut frontend = Frontend::new(fixtures::no_sql);
    let known = frontend.compile(&repo).unwrap();
    assert_eq!(known.names.tables["pipeline.tlane:out"].schema[0].name, "id");
    repo.add("other/_types.py", "from dataclasses import dataclass\n@dataclass\nclass Row:\n    label: str");
    for import in [
        "from other._types import Row",
        "import ops._types\nfrom other._types import Row",
        "import ops._types\nfrom ..other._types import Row",
    ] {
        repo.add(LEAF, source(import));
        let report = frontend.check(&repo).unwrap();
        assert!(
            report.compilation.is_none(),
            "handwritten Row(label: str) replaced generated Row(id: int) through {import}"
        );
        assert!(report.diagnostics.iter().any(|d| d.file == LEAF));
    }
    repo.add(LEAF, valid);
    frontend.compile(&repo).unwrap();
}

#[test]
fn both_qualified_and_relative_imports_must_reach_the_generated_module() {
    let mut repo = InMemoryVfs::default();
    let file = "ops/extra/copy.py";
    repo.add(
        "pipeline.tlane",
        format!(r#"type Row {{ id:int }} from "{file}" import copy external rows:Row let out=copy(rows)"#),
    );
    repo.add("ops/extra/_types.py", "from dataclasses import dataclass\n@dataclass\nclass Row:\n    x:str");
    for (path, body) in generate(&repo).unwrap() {
        repo.add(&path, body);
    }
    let mut compiler = Frontend::new(fixtures::no_sql);
    let source = |import: &str| format!("{import}\ndef copy(x:m.Row)->m.Row: return x");
    for import in ["from .. import _types as m", "import ops._types as m"] {
        repo.add(file, source(import));
        let c = compiler.compile(&repo).unwrap();
        assert_eq!(c.names.tables["pipeline.tlane:out"].schema[0].name, "id");
    }
    for import in ["from . import _types as m", "import ops.extra._types as m"] {
        repo.add(file, source(&format!("import ops._types\n{import}")));
        let e = compiler.compile(&repo).unwrap_err();
        assert!(e.to_string().contains("m.Row"), "{e}");
    }
}

#[test]
fn quoting_an_annotation_cannot_hide_a_generator_kind_mismatch() {
    for (prefix, good, bad) in [("async ", "AsyncIterator", "Iterator"), ("", "Iterator", "AsyncIterator")] {
        let mut repo = InMemoryVfs::default();
        let method = |annotation: &str| {
            format!(
                "from typing import Iterator, AsyncIterator\n{prefix}def copy(x:int)->{annotation}: yield x"
            )
        };
        repo.add(LEAF, method(&format!("'{good}[int]'")));
        inspect(&repo, LEAF, "copy").unwrap();
        for annotation in [format!("{bad}[int]"), format!("'{bad}[int]'")] {
            repo.add(LEAF, method(&annotation));
            let bad = inspect(&repo, LEAF, "copy").expect_err(&annotation).to_string();
            assert!(bad.contains("async"), "{bad}");
        }
    }
}

#[test]
fn tensor_shape_in_a_python_return_cannot_introduce_an_invalid_storage_type() {
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", r#"from "ops/copy.py" import copy let out=copy(1)"#);
    let method =
        |shape: &str| format!("from tensorlane import Tensor\ndef copy(x:int)->'Tensor[{shape}]': ...");
    repo.add(LEAF, method("f32, 2"));
    let mut frontend = Frontend::new(fixtures::no_sql);
    let graph = frontend.compile(&repo).unwrap();
    assert_eq!(
        graph.names.tables["pipeline.tlane:out"].schema[0].ty,
        TypeSpec::Tensor(vec!["f32".into(), "2".into()])
    );
    for shape in [
        "alien, 2",
        "bool, 0",
        "f32, -1",
        "f64, missing",
        "f32",
        "f32, 1, 0",
        "i64, 18_446_744_073_709_551_616",
        "u8, True",
        "i32, 2.0",
    ] {
        repo.add(LEAF, method(shape));
        let report = frontend.check(&repo).unwrap();
        assert!(report.compilation.is_none(), "accepted invalid Tensor[{shape}]");
        assert!(report.diagnostics.iter().any(|d| d.file == LEAF));
    }
}

#[test]
fn python_tensor_parameters_preserve_positive_dimensions_and_element_type() {
    let mut repo = InMemoryVfs::default();
    let method =
        |shape: &str| format!("from tensorlane import Tensor as T\ndef copy(x:T[{shape}])->int: return 0");
    repo.add(LEAF, method("u16, 1_024, 18_446_744_073_709_551_615"));
    let signature = inspect(&repo, LEAF, "copy").unwrap();
    assert_eq!(
        signature.params[0].ty,
        Annotation::Cell(TypeSpec::Tensor(vec!["u16".into(), "1024".into(), u64::MAX.to_string()]))
    );
    for value in ["bool, 0", "unknown, 3", "f64, absent", "u16, 1+1"] {
        repo.add(LEAF, method(value));
        assert!(inspect(&repo, LEAF, "copy").is_err(), "{value}");
    }
}

#[test]
fn matching_generated_bytes_still_require_the_declared_python_imports() {
    for (field, module, member) in [("blob", "pathlib", "Path"), ("timestamp", "datetime", "datetime")] {
        for ty in [field.to_owned(), format!("list[{field}?]?")] {
            let mut repo = InMemoryVfs::default();
            repo.add(
                "pipeline.tlane",
                format!(
                    r#"type Row {{ datum:{ty} }} from "{LEAF}" import copy external rows:Row let out=copy(rows)"#
                ),
            );
            repo.add(LEAF, "from ._types import Row\ndef copy(x:Row)->Row: return x");
            let code = generate(&repo).unwrap();
            repo.add(PYTHON, code[PYTHON].as_str());
            let mut frontend = Frontend::new(fixtures::no_sql);
            let fake = format!("class {member}: pass");
            repo.add(&format!("ops/{module}.py"), fake.clone());
            frontend.compile(&repo).unwrap();
            for path in [format!("{module}.py"), format!("{module}/__init__.py")] {
                let mut edited = repo.clone();
                edited.add(&path, fake.clone());
                let error = frontend.compile(&edited).expect_err(&path).to_string();
                assert!(error.contains(member), "{path}: {error}");
                assert!(Frontend::new(fixtures::no_sql).compile(&edited).is_err());
                frontend.compile(&repo).unwrap();
            }
        }
    }
}

fn with_records(imports: &str, ty: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "pipeline.tlane",
        format!(r#"type Row {{ id:int }} from "{LEAF}" import copy external rows:Row let out=copy(rows)"#),
    );
    repo.add(LEAF, format!("{imports}\ndef copy(x: {ty}) -> {ty}: return x"));
    let code = generate(&repo).unwrap();
    repo.add(PYTHON, code[PYTHON].as_str());
    repo
}

#[test]
fn a_module_takes_precedence_over_a_namespace_package() {
    for (imports, ty) in [
        ("from . import _types", "_types.Row"),
        ("from ops import _types", "_types.Row"),
        ("from ops._types import Row", "Row"),
        ("import ops._types", "ops._types.Row"),
        ("import ops._types as schema", "schema.Row"),
    ] {
        let repo = with_records(imports, ty);
        let mut frontend = Frontend::new(fixtures::no_sql);
        frontend.compile(&repo).unwrap();
        let mut edited = repo.clone();
        edited.add("ops.py", "class Local: pass");
        assert!(frontend.compile(&edited).is_err(), "ops.py did not mask {imports}");
        assert!(Frontend::new(fixtures::no_sql).compile(&edited).is_err());
        edited.add("ops/__init__.py", "");
        frontend.compile(&edited).unwrap();
        frontend.compile(&repo).unwrap();
    }
}

#[test]
fn importing_a_package_member_respects_an_existing_binding() {
    for (imports, ty, valid) in [
        ("from . import _types as m", "m.Row", false),
        ("from ops import _types", "_types.Row", false),
        ("from ops._types import Row", "Row", true),
        ("import ops._types", "ops._types.Row", true),
        ("import ops._types as m", "m.Row", true),
    ] {
        let repo = with_records(imports, ty);
        let mut frontend = Frontend::new(fixtures::no_sql);
        frontend.compile(&repo).unwrap();
        let mut edited = repo.clone();
        edited.add("ops/__init__.py", "class _types:\n    class Row: pass");
        assert_eq!(frontend.compile(&edited).is_ok(), valid, "package binding ignored by {imports}");
        assert_eq!(Frontend::new(fixtures::no_sql).compile(&edited).is_ok(), valid);
        frontend.compile(&repo).unwrap();
    }
}

#[test]
fn loading_the_module_later_keeps_an_already_bound_package_member() {
    for (imports, valid) in [
        ("from . import _types as m\nfrom ._types import Row as Good", false),
        ("from ._types import Row as Good\nfrom . import _types as m", true),
        ("from ops import _types as m\nimport ops._types", false),
        ("import ops._types\nfrom ops import _types as m", true),
        ("from ops import _types as m\nimport ops._types as m", true),
        ("import ops._types as m\nfrom ops import _types as m", true),
    ] {
        let repo = with_records(imports, "m.Row");
        let mut compiler = Frontend::new(fixtures::no_sql);
        compiler.compile(&repo).unwrap();
        let mut edited = repo.clone();
        edited.add("ops/__init__.py", "class _types:\n    class Row: pass");
        assert_eq!(compiler.compile(&edited).is_ok(), valid, "wrong binding order for {imports}");
        edited.add("ops/__init__.py", "from . import _types");
        compiler.compile(&edited).unwrap();
        compiler.compile(&repo).unwrap();
    }
}

#[test]
fn an_exported_function_does_not_depend_on_the_masked_child_module() {
    let mut repo = InMemoryVfs::default();
    repo.add(LEAF, "from . import double\ndef copy(x:int)->int: return double(x)");
    repo.add("ops/__init__.py", "def double(x): return x+x");
    let expected = inspect(&repo, LEAF, "copy").unwrap().hash;
    repo.add("ops/double.py", "def triple(x): return 3*x");
    let actual = inspect(&repo, LEAF, "copy").unwrap().hash;
    assert_eq!(expected, actual, "unrelated child changed the operation hash");
    repo.add("ops/__init__.py", "def double(x): return 2*x");
    assert_ne!(expected, inspect(&repo, LEAF, "copy").unwrap().hash);
}

#[test]
fn dotted_imports_follow_the_bound_root_and_reexported_module() {
    let hidden = "class _types:\n    class Row: pass";
    let relay = "from . import _types as schema";
    for (imports, ty, init, valid) in [
        ("import ops._types\nimport other as ops", "ops._types.Row", "", false),
        ("import other as ops\nimport ops._types", "ops._types.Row", "", true),
        ("import ops._types\nimport ops as parent", "parent._types.Row", "", true),
        ("from .relay import schema as m", "m.Row", "", true),
        ("from . import relay", "relay.schema.Row", "", true),
        ("from .relay import schema as m\nimport ops._types", "m.Row", hidden, false),
        ("import ops._types\nfrom .relay import schema as m", "m.Row", hidden, true),
        ("import ops._types as m", "m.Row", "from ._types import Row\n_types = None", false),
    ] {
        let mut repo = with_records(imports, ty);
        repo.add("ops/relay.py", relay);
        repo.add("other.py", hidden);
        if init.is_empty() {
            assert_eq!(Frontend::new(fixtures::no_sql).compile(&repo).is_ok(), valid, "namespace {ty}");
        }
        repo.add("ops/__init__.py", init);
        let result = Frontend::new(fixtures::no_sql).compile(&repo);
        assert_eq!(result.is_ok(), valid, "wrong binding for {ty} after {imports}");
    }
}

#[test]
fn a_relative_import_must_stay_inside_the_top_level_package() {
    let repo = with_records("from ..ops._types import Row", "Row");
    let e = Frontend::new(fixtures::no_sql).compile(&repo).unwrap_err();
    assert!(e.to_string().contains("relative import"), "{e}");
}
