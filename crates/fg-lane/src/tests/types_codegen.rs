use crate::ast::{Item, TypeBody, TypeExpr};
use crate::check::check;
use crate::codegen::{CodegenStyle, default_package_name, generate_python_package};
use crate::lower::lower;
use crate::parser::parse;
use crate::pyast::PyField;
use crate::resolve::{load_project, resolve_file};
use crate::types::check_structural_compat;
use fg_logic::ir::Node;
use std::path::Path;
use tempfile::tempdir;

#[test]
fn parse_record_and_union_types() {
    let src = r#"
        type Clip {
            id: str
            audio: blob
            text: str
            language: str?
            tags: list[str]
            meta: dict[str, float]?
            type: str,
        }

        type MetricRecord { id: str, stage: str, step: int, loss: float, accuracy: float }
        type CheckpointRecord { id: str, path: str }
        type TrainEvent = MetricRecord | CheckpointRecord
    "#;
    let file = parse(src).expect("parse type decls");
    assert_eq!(file.items.len(), 4);

    let Item::Type(clip) = &file.items[0] else { panic!("expected TypeDecl") };
    assert_eq!(clip.name, "Clip");
    let TypeBody::Record(fields) = &clip.body else { panic!("expected Record") };
    assert_eq!(fields.len(), 7);
    assert_eq!(fields[0].name, "id");
    assert_eq!(fields[0].ty, TypeExpr::Named("str".into()));
    assert_eq!(fields[3].ty, TypeExpr::Optional(Box::new(TypeExpr::Named("str".into()))));
    assert_eq!(fields[4].ty, TypeExpr::List(Box::new(TypeExpr::Named("str".into()))));
    assert_eq!(
        fields[5].ty,
        TypeExpr::Optional(Box::new(TypeExpr::Dict(
            Box::new(TypeExpr::Named("str".into())),
            Box::new(TypeExpr::Named("float".into())),
        )))
    );
    assert_eq!(fields[6].name, "type");

    let Item::Type(ev) = &file.items[3] else { panic!("expected Union TypeDecl") };
    assert_eq!(ev.name, "TrainEvent");
    assert_eq!(ev.body, TypeBody::Union(vec!["MetricRecord".into(), "CheckpointRecord".into()]));
}

#[test]
fn cross_file_import_table_binding_and_typed_split_view() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("types.tlane"),
        r#"
            type Clip {
                id: str
                audio: blob
                text: str
                language: str?
                tags: list[str]
            }

            type MetricRecord {
                id: str
                stage: str
                step: int
                loss: float
                accuracy: float
            }

            type CheckpointRecord {
                id: str
                step: int
                path: str
            }

            type TrainEvent = MetricRecord | CheckpointRecord
        "#,
    )
    .unwrap();

    std::fs::write(
        dir.path().join("ops.py"),
        r#"
def predict_mos(audio: bytes) -> float:
    return 4.2

def train_sft(rows):
    yield {"id": "1", "stage": "sft", "step": 1, "loss": 0.5, "accuracy": 0.9}
"#,
    )
    .unwrap();

    std::fs::write(
        dir.path().join("main.tlane"),
        r#"
            import ./types.tlane
            from python("./ops.py") import predict_mos, train_sft

            let raw_clips *= Clip
            let enriched *= Clip {
                utmos $= predict_mos(enriched.audio)
            }
            let sft_split = train_sft(stream(raw_clips))
            let metrics *= {
                from sft_split[MetricRecord]
            }
        "#,
    )
    .unwrap();

    let resolved = load_project(&dir.path().join("main.tlane")).expect("resolve");
    let report = check(&resolved, false).expect("check");

    assert!(report.records.contains_key("Clip"));
    assert!(report.records.contains_key("MetricRecord"));

    let raw_schema = &report.tables["raw_clips"];
    assert!(raw_schema.is_editable_root);
    assert_eq!(raw_schema.columns.get("audio").map(String::as_str), Some("blob"));
    assert_eq!(raw_schema.columns.get("language").map(String::as_str), Some("str?"));

    let enr_schema = &report.tables["enriched"];
    assert!(enr_schema.is_editable_root);
    assert_eq!(enr_schema.columns.get("audio").map(String::as_str), Some("blob"));
    assert_eq!(enr_schema.columns.get("utmos").map(String::as_str), Some("float"));

    let met_schema = &report.tables["metrics"];
    assert_eq!(met_schema.columns.get("loss").map(String::as_str), Some("float"));
    assert_eq!(met_schema.columns.get("step").map(String::as_str), Some("int"));

    let lowered = lower(&resolved, &report);
    let raw_init = lowered.tables.iter().find(|t| t.name == "main.main.raw_clips").expect("raw_clips TableInit");
    assert!(raw_init.options.create_only);
    assert!(raw_init.options.disk_cache == Some(true));
    assert_eq!(raw_init.fields.len(), 5);

    let split_view_sql = lowered
        .graph
        .nodes
        .values()
        .find_map(|n| match n {
            Node::View { sql, .. } if sql.contains("MetricRecord") => Some(sql.as_str()),
            _ => None,
        })
        .expect("typed split view SQL");
    assert!(split_view_sql.contains("\"stage\""));
    assert!(split_view_sql.contains("\"loss\""));
    assert!(split_view_sql.contains("__fg_type = 'MetricRecord'"));
}

#[test]
fn structural_compat_unit() {
    let f = |n: &str, a: &str| PyField { name: n.into(), annotation: a.into() };
    let actual = vec![f("id", "str"), f("audio", "blob"), f("step", "int"), f("extra_col", "list[str]")];
    let expected = vec![f("id", "str"), f("audio", "bytes"), f("step", "float"), f("lang", "str | None")];
    assert!(check_structural_compat(&actual, &expected).is_ok());

    let missing_req = vec![f("id", "str"), f("text", "str")];
    let err = check_structural_compat(&actual, &missing_req).unwrap_err();
    assert!(err.iter().any(|e| e.contains("missing required field 'text'")));

    let wrong_ty = vec![f("id", "int")];
    let err = check_structural_compat(&actual, &wrong_ty).unwrap_err();
    assert!(err.iter().any(|e| e.contains("incompatible type")));

    let opt_to_req_actual = vec![f("id", "str?")];
    let opt_to_req_exp = vec![f("id", "str")];
    assert!(check_structural_compat(&opt_to_req_actual, &opt_to_req_exp).is_err());
}

#[test]
fn structural_subtyping_in_fg_check() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        r#"
from typing import Iterator, Protocol, TypedDict

class ExternalAudioRow(TypedDict):
    id: str
    audio: bytes
    note: str | None

class ScoreProto(Protocol):
    id: str
    score: float

def score_one(row: ExternalAudioRow) -> float:
    return 1.0

def summarize(rows: Iterator[ScoreProto]) -> float:
    return 0.0
"#,
    )
    .unwrap();

    // Pass: extra columns (text, tags) + different type name (Clip vs ExternalAudioRow) + int -> float
    let ok_tlane = dir.path().join("ok.tlane");
    std::fs::write(
        &ok_tlane,
        r#"
            from python("./ops.py") import score_one, summarize

            type Clip {
                id: str
                audio: blob
                text: str
                tags: list[str]
                score: int
            }

            let clips *= Clip {
                s $= score_one(clips)
            }
            let total $= summarize(stream(clips))
        "#,
    )
    .unwrap();
    let res = load_project(&ok_tlane).unwrap();
    check(&res, false).expect("structural subtyping should pass");

    // Fail: missing required field `audio`
    let bad_missing = dir.path().join("missing.tlane");
    std::fs::write(
        &bad_missing,
        r#"
            from python("./ops.py") import score_one

            type BadClip {
                id: str
                text: str
            }

            let clips *= BadClip {
                s $= score_one(clips)
            }
        "#,
    )
    .unwrap();
    let diags = check(&load_project(&bad_missing).unwrap(), false).unwrap_err();
    assert!(diags.iter().any(|d| d.message.contains("missing required field 'audio'")));

    // Fail: incompatible field type (`audio: int` vs `bytes`)
    let bad_ty = dir.path().join("bad_ty.tlane");
    std::fs::write(
        &bad_ty,
        r#"
            from python("./ops.py") import score_one

            type WrongClip {
                id: str
                audio: int
            }

            let clips *= WrongClip {
                s $= score_one(clips)
            }
        "#,
    )
    .unwrap();
    let diags = check(&load_project(&bad_ty).unwrap(), false).unwrap_err();
    assert!(diags.iter().any(|d| d.message.contains("field 'audio' has incompatible type")));
}

#[test]
fn codegen_dataclass_and_typeddict_packages() {
    assert_eq!(default_package_name(Path::new("types.tlane")), "types_pkg");
    assert_eq!(default_package_name(Path::new("audio-data.tlane")), "audio_data_types");
    assert_eq!(default_package_name(Path::new("audio_types.tlane")), "audio_types");

    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("base.tlane"),
        r#"
            type MetricRecord {
                id: str
                stage: str
                step: int
                loss: float
                accuracy: float
            }
        "#,
    )
    .unwrap();
    let entry = dir.path().join("schema.tlane");
    std::fs::write(
        &entry,
        r#"
            import ./base.tlane

            type TrainEvent = MetricRecord | CheckpointRecord

            type CheckpointRecord {
                id: str
                step: int
                path: str
            }

            type Clip {
                id: str
                language: str?
                audio: blob
                text: str
                tags: list[str]
                meta: dict[str, float]?
            }
        "#,
    )
    .unwrap();

    // Dataclass style
    let out_dc = dir.path().join("out_dc");
    let rep_dc = generate_python_package(&entry, &out_dc, Some("my_schemas"), CodegenStyle::Dataclass)
        .expect("codegen dataclass");
    assert_eq!(rep_dc.package, "my_schemas");
    assert_eq!(rep_dc.type_count, 4);
    assert_eq!(rep_dc.files.len(), 4);
    assert!(out_dc.join("pyproject.toml").is_file());
    assert!(out_dc.join("my_schemas/py.typed").is_file());

    let dc_py = std::fs::read_to_string(out_dc.join("my_schemas/types.py")).unwrap();
    assert!(dc_py.contains("from __future__ import annotations"));
    assert!(dc_py.contains("from dataclasses import dataclass"));
    assert!(dc_py.contains("from typing import TypeAlias"));
    assert!(dc_py.contains("TrainEvent: TypeAlias = MetricRecord | CheckpointRecord"));
    // Records must appear before union alias
    let pos_ckpt = dc_py.find("class CheckpointRecord:").unwrap();
    let pos_union = dc_py.find("TrainEvent: TypeAlias").unwrap();
    assert!(pos_ckpt < pos_union);
    // Optional fields must appear after required fields in dataclass
    let pos_audio = dc_py.find("    audio: bytes").unwrap();
    let pos_lang = dc_py.find("    language: str | None = None").unwrap();
    assert!(pos_audio < pos_lang);

    // TypedDict style
    let out_td = dir.path().join("out_td");
    let rep_td =
        generate_python_package(&entry, &out_td, None, CodegenStyle::TypedDict).expect("codegen typeddict");
    assert_eq!(rep_td.package, "schema_types");
    let td_py = std::fs::read_to_string(out_td.join("schema_types/types.py")).unwrap();
    assert!(td_py.contains("from typing import TypeAlias, TypedDict"));
    assert!(td_py.contains("class Clip(TypedDict):"));
    assert!(td_py.contains("    language: str | None"));
    assert!(td_py.contains("    meta: dict[str, float] | None"));

    // Verify both generated packages actually import cleanly in Python
    let py_check = format!(
        "import sys; \
         sys.path.insert(0, {:?}); \
         import my_schemas as dc; \
         c = dc.Clip(id='1', audio=b'abc', text='hi', tags=['a']); \
         assert c.language is None and type(c).__name__ == 'Clip'; \
         sys.path.insert(0, {:?}); \
         import schema_types as td; \
         assert 'Clip' in td.__all__ and 'TrainEvent' in td.__all__",
        out_dc.display().to_string(),
        out_td.display().to_string(),
    );
    let status = std::process::Command::new("python3").args(["-c", &py_check]).status().expect("run python3");
    assert!(status.success(), "generated Python packages failed to import");
}

#[test]
fn inline_single_file_type_binding() {
    let src = r#"
        type Item { id: str, score: float }
        let items $= Item
    "#;
    let res = resolve_file(parse(src).unwrap()).unwrap();
    let rep = check(&res, false).unwrap();
    assert!(rep.tables["items"].is_editable_root);
    assert_eq!(rep.tables["items"].columns.get("score").map(String::as_str), Some("float"));
}

#[test]
fn sql_hygiene_forbids_union_and_query_macros_and_strict_unnest() {
    let dir = tempfile::tempdir().unwrap();
    let write_and_check = |name: &str, src: &str, strict: bool| {
        let p = dir.path().join(name);
        std::fs::write(&p, src).unwrap();
        let res = load_project(&p).unwrap();
        check(&res, strict)
    };
    let union_err = write_and_check(
        "u.tlane",
        "let a $= { id: str }\nlet b $= { id: str }\nlet u $= sql`SELECT id FROM ${a} UNION ALL SELECT id FROM ${b}`\n",
        false,
    )
    .unwrap_err();
    assert!(union_err.iter().any(|d| d.message.contains("UNION is not allowed")), "{union_err:?}");

    let macro_err = write_and_check(
        "m.tlane",
        "fn bad(col) { return sql`lower(trim(${col}))` }\nlet a $= { id: str }\nlet v $= sql`SELECT ${bad(sql`src.id`)} AS x FROM ${a} src`\n",
        false,
    )
    .unwrap_err();
    assert!(
        macro_err.iter().any(|d| d.message.contains("cannot return sql directly")),
        "{macro_err:?}"
    );

    let unnest_src = "let a $= { id: str }\nlet v $= sql`SELECT unnest(id) AS x FROM ${a}`\n";
    assert!(write_and_check("un.tlane", unnest_src, false).is_ok());
    let strict_err = write_and_check("un.tlane", unnest_src, true).unwrap_err();
    assert!(strict_err.iter().any(|d| d.message.contains("UNNEST/LATERAL")), "{strict_err:?}");

    // Single-letter SQL table alias rejected in strict mode, descriptive alias passes.
    let alias_bad = "let a $= { id: str }\nlet v $= sql`SELECT s.id FROM ${a} s WHERE s.id <> ''`\n";
    assert!(write_and_check("ab.tlane", alias_bad, false).is_ok());
    let alias_err = write_and_check("ab.tlane", alias_bad, true).unwrap_err();
    assert!(alias_err.iter().any(|d| d.message.contains("single-letter SQL table alias 's'")), "{alias_err:?}");

    // Inline SQL expression + WHERE/JOIN + string literal 'UNION' must pass even in strict mode.
    let ok_src = "let a $= { id: str }\nlet v $= sql`SELECT lower(trim(src.id)) AS x, 'UNION ALL' AS tag FROM ${a} src WHERE src.id <> ''`\n";
    assert!(write_and_check("ok.tlane", ok_src, true).is_ok());
}

#[test]
fn check_rejects_dict_and_undeclared_custom_types() {
    let dir = tempfile::tempdir().unwrap();
    let check_src = |name: &str, src: &str| {
        let p = dir.path().join(name);
        std::fs::write(&p, src).unwrap();
        let resolved = load_project(&p).unwrap();
        check(&resolved, false)
    };

    // 1. Single flat `dict` / `dict[str, int]` is allowed; nested `dict[str, dict[...]]` & `list[dict[...]]` are rejected.
    assert!(check_src("flat_dict.tlane", "let t $= {\n  id: str\n  meta: dict[str, int]\n  raw: dict\n}\n").is_ok());
    for (idx, bad_ty) in ["dict[str, dict[str, int]]", "list[dict[str, int]]", "list[dict]"]
        .iter()
        .enumerate()
    {
        let src = format!("let t $= {{\n  id: str\n  meta: {bad_ty}\n}}\n");
        let err = check_src(&format!("bad_dict_{idx}.tlane"), &src).unwrap_err();
        assert!(
            err.iter().any(|d| d.message.contains("not allowed")),
            "expected nested/list dict rejection for '{bad_ty}', got {err:?}"
        );
    }

    // 2. Undeclared custom type `FetchedPage` or `list[FetchedPage]` is rejected.
    let err_undecl = check_src("undecl.tlane", "let t $= {\n  id: str\n  page: FetchedPage\n}\n").unwrap_err();
    assert!(
        err_undecl.iter().any(|d| d.message.contains("undeclared custom type 'FetchedPage'")),
        "expected undeclared custom type error, got {err_undecl:?}"
    );

    // 3. Declaring `type FetchedPage { ... }` makes `FetchedPage` and `list[FetchedPage]` pass!
    let ok = check_src(
        "decl.tlane",
        "type FetchedPage {\n  url: str\n  status: int\n}\nlet t $= {\n  id: str\n  page: FetchedPage\n  pages: list[FetchedPage]\n}\n",
    );
    assert!(ok.is_ok(), "declared custom type should pass, got {ok:?}");
}
