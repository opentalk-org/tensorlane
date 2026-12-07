use crate::ast::{Item, TypeBody, TypeExpr};
use crate::check::check;
use crate::codegen::{CodegenStyle, generate_python_file};
use crate::lower::lower;
use crate::parser::parse;
use crate::pyast::PyField;
use crate::resolve::{load_project, resolve_file};
use crate::types::check_structural_compat;
use fg_logic::ir::Node;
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

            let raw_clips $~= Clip
            let enriched $~= Clip {
                utmos $= predict_mos(enriched.audio)
            }
            let sft_split = train_sft(stream(raw_clips))
            let metrics $~= {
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
    let raw_init =
        lowered.tables.iter().find(|t| t.name == "main.main.raw_clips").expect("raw_clips TableInit");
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

            type ExternalAudioRow {
                id: str
                audio: blob
                note: str?
            }

            type ScoreProto {
                id: str
                score: float
            }

            type Clip {
                id: str
                audio: blob
                text: str
                tags: list[str]
                score: int
            }

            let clips $~= Clip {
                id: str
            }
            let total $= summarize(stream(clips))
        "#,
    )
    .unwrap();
    let res = load_project(&ok_tlane).unwrap();
    check(&res, false).expect("structural subtyping via stream(clips) should pass");

    // Fail: passing whole table `clips` to per-row op `score_one` is rejected
    let whole_tbl = dir.path().join("whole_tbl.tlane");
    std::fs::write(
        &whole_tbl,
        r#"
            from python("./ops.py") import score_one

            type ExternalAudioRow {
                id: str
                audio: blob
                note: str?
            }

            type Clip {
                id: str
                audio: blob
            }

            let clips $~= Clip {
                s $= score_one(clips)
            }
        "#,
    )
    .unwrap();
    let diags = check(&load_project(&whole_tbl).unwrap(), false).unwrap_err();
    assert!(
        diags.iter().any(|d| d.message.contains("cannot pass whole table 'clips' to 'score_one'")),
        "{diags:?}"
    );

    // Fail: missing required field `score` on stream
    let bad_missing = dir.path().join("missing.tlane");
    std::fs::write(
        &bad_missing,
        r#"
            from python("./ops.py") import summarize

            type ScoreProto {
                id: str
                score: float
            }

            type BadClip {
                id: str
                text: str
            }

            let clips $~= BadClip {
                id: str
            }
            let total $= summarize(stream(clips))
        "#,
    )
    .unwrap();
    let diags = check(&load_project(&bad_missing).unwrap(), false).unwrap_err();
    assert!(diags.iter().any(|d| d.message.contains("missing required field 'score'")), "{diags:?}");

    // Fail: incompatible field type (`score: str` vs `float`) on stream
    let bad_ty = dir.path().join("bad_ty.tlane");
    std::fs::write(
        &bad_ty,
        r#"
            from python("./ops.py") import summarize

            type ScoreProto {
                id: str
                score: float
            }

            type WrongClip {
                id: str
                score: str
            }

            let clips $~= WrongClip {
                id: str
            }
            let total $= summarize(stream(clips))
        "#,
    )
    .unwrap();
    let diags = check(&load_project(&bad_ty).unwrap(), false).unwrap_err();
    assert!(diags.iter().any(|d| d.message.contains("field 'score' has incompatible type")), "{diags:?}");
}

#[test]
fn codegen_dataclass_and_typeddict_files() {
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
    let out_dc = dir.path().join("out_dc/my_schemas.py");
    let rep_dc = generate_python_file(&entry, &out_dc, CodegenStyle::Dataclass).expect("codegen dataclass");
    assert_eq!(rep_dc.out_file, out_dc);
    assert_eq!(rep_dc.type_count, 4);
    assert!(out_dc.is_file());

    let dc_py = std::fs::read_to_string(&out_dc).unwrap();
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
    let out_td = dir.path().join("out_td/schema_types.py");
    let rep_td = generate_python_file(&entry, &out_td, CodegenStyle::TypedDict).expect("codegen typeddict");
    assert_eq!(rep_td.out_file, out_td);
    let td_py = std::fs::read_to_string(&out_td).unwrap();
    assert!(td_py.contains("from typing import TypeAlias, TypedDict"));
    assert!(td_py.contains("class Clip(TypedDict):"));
    assert!(td_py.contains("    language: str | None"));
    assert!(td_py.contains("    meta: dict[str, float] | None"));

    // Verify both generated modules actually import cleanly in Python
    let py_check = format!(
        "import sys; \
         sys.path.insert(0, {:?}); \
         import my_schemas as dc; \
         c = dc.Clip(id='1', audio=b'abc', text='hi', tags=['a']); \
         assert c.language is None and type(c).__name__ == 'Clip'; \
         sys.path.insert(0, {:?}); \
         import schema_types as td; \
         assert hasattr(td, 'Clip') and hasattr(td, 'TrainEvent')",
        out_dc.parent().unwrap().display().to_string(),
        out_td.parent().unwrap().display().to_string(),
    );
    let status = std::process::Command::new("python3").args(["-c", &py_check]).status().expect("run python3");
    assert!(status.success(), "generated Python modules failed to import");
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
    assert!(macro_err.iter().any(|d| d.message.contains("cannot return sql directly")), "{macro_err:?}");

    let unnest_src = "let a $= { id: str }\nlet v $= sql`SELECT unnest(id) AS x FROM ${a}`\n";
    assert!(write_and_check("un.tlane", unnest_src, false).is_ok());
    let strict_err = write_and_check("un.tlane", unnest_src, true).unwrap_err();
    assert!(strict_err.iter().any(|d| d.message.contains("UNNEST/LATERAL")), "{strict_err:?}");

    // Single-letter SQL table alias rejected in strict mode, descriptive alias passes.
    let alias_bad = "let a $= { id: str }\nlet v $= sql`SELECT s.id FROM ${a} s WHERE s.id <> ''`\n";
    assert!(write_and_check("ab.tlane", alias_bad, false).is_ok());
    let alias_err = write_and_check("ab.tlane", alias_bad, true).unwrap_err();
    assert!(
        alias_err.iter().any(|d| d.message.contains("single-letter SQL table alias 's'")),
        "{alias_err:?}"
    );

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
    assert!(
        check_src("flat_dict.tlane", "let t $= {\n  id: str\n  meta: dict[str, int]\n  raw: dict\n}\n")
            .is_ok()
    );
    for (idx, bad_ty) in
        ["dict[str, dict[str, int]]", "list[dict[str, int]]", "list[dict]"].iter().enumerate()
    {
        let src = format!("let t $= {{\n  id: str\n  meta: {bad_ty}\n}}\n");
        let err = check_src(&format!("bad_dict_{idx}.tlane"), &src).unwrap_err();
        assert!(
            err.iter().any(|d| d.message.contains("not allowed")),
            "expected nested/list dict rejection for '{bad_ty}', got {err:?}"
        );
    }

    // 2. Undeclared custom type `FetchedPage` or `list[FetchedPage]` is rejected.
    let err_undecl =
        check_src("undecl.tlane", "let t $= {\n  id: str\n  page: FetchedPage\n}\n").unwrap_err();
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

#[test]
fn strict_rejects_untyped_dict_and_missing_param_types() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        r#"
def bad_list_dict(rows: list[dict]) -> list[str]:
    return [str(r) for r in rows]

def bad_bare_dict(row: dict) -> str:
    return str(row)

def bad_missing_param(x) -> str:
    return str(x)
"#,
    )
    .unwrap();
    let p = dir.path().join("bad.tlane");
    std::fs::write(
        &p,
        r#"
from python("./ops.py") import bad_list_dict, bad_bare_dict, bad_missing_param
let t $= {
  id: str
  a $= bad_list_dict(t)
  b $= bad_bare_dict(t)
  c $= bad_missing_param(t.id)
}
"#,
    )
    .unwrap();
    let diags = check(&load_project(&p).unwrap(), true).unwrap_err();
    assert!(diags.iter().any(|d| d.message.contains("bad_list_dict") && d.message.contains("list[dict]")));
    assert!(diags.iter().any(|d| d.message.contains("bad_bare_dict") && d.message.contains("'dict'")));
    assert!(diags.iter().any(|d| d.message.contains("bad_missing_param") && d.message.contains("missing type annotation")));
}

#[test]
fn strict_rejects_typeddict_total_false_and_untyped_record_fields_and_type_decl_dict_any() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        r#"
from typing import Any, TypedDict
from dataclasses import dataclass

class PartialRow(TypedDict, total=False):
    id: str
    note: str

class BadTypedDict(TypedDict):
    id: str
    raw: dict
    meta: Any
    items: list[dict]

@dataclass
class BadDataclass:
    id: str
    payload: object
"#,
    )
    .unwrap();
    let p = dir.path().join("bad_rec.tlane");
    std::fs::write(
        &p,
        r#"
from python("./ops.py") import PartialRow, BadTypedDict, BadDataclass

type BadTlane {
  raw: dict
  dyn_val: any
  good_map: dict[str, int]
}
"#,
    )
    .unwrap();
    let diags = check(&load_project(&p).unwrap(), true).unwrap_err();
    assert!(
        diags.iter().any(|d| d.message.contains("TypedDict 'PartialRow' uses total=False")),
        "missing total=False error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("BadTypedDict") && d.message.contains("'raw'")),
        "missing BadTypedDict.raw error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("BadTypedDict") && d.message.contains("'meta'")),
        "missing BadTypedDict.meta error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("BadTypedDict") && d.message.contains("'items'")),
        "missing BadTypedDict.items error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("BadDataclass") && d.message.contains("'payload'")),
        "missing BadDataclass.payload error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("bare 'dict' is not allowed")),
        "missing bare dict in type decl error: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("untyped 'any' is not allowed")),
        "missing any in type decl error: {diags:?}"
    );
}

#[test]
fn stale_generated_types_detects_typeddict_global_hash_and_manifest_codegen() {
    let dir = tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(".git")).unwrap();
    let schema = dir.path().join("schema.tlane");
    std::fs::write(&schema, "type Item {\n  id: str\n  score: float\n}\n").unwrap();
    let out = dir.path().join("gen/item_types.py");
    generate_python_file(&schema, &out, CodegenStyle::TypedDict).unwrap();

    std::fs::write(
        dir.path().join("fg.toml"),
        "[[codegen]]\nfile = \"schema.tlane\"\nout = \"gen/item_types.py\"\nstyle = \"typeddict\"\n",
    )
    .unwrap();
    // Freshly generated -> check passes.
    assert!(check(&load_project(&schema).unwrap(), true).is_ok());

    // Mutate schema.tlane without regenerating -> check fails with stale generated type.
    std::fs::write(&schema, "type Item {\n  id: str\n  score: float\n  label: str\n}\n").unwrap();
    let diags = check(&load_project(&schema).unwrap(), true).unwrap_err();
    assert!(
        diags.iter().any(|d| d.message.contains("stale generated type 'Item'")),
        "expected stale generated type error, got {diags:?}"
    );
}

#[test]
fn strict_multi_writer_schema_alignment() {
    let dir = tempdir().unwrap();
    let check_strict = |name: &str, src: &str| {
        let p = dir.path().join(name);
        std::fs::write(&p, src).unwrap();
        check(&load_project(&p).unwrap(), true)
    };

    // (a) Mismatched columns in `from [...a, ...b]` fails strict check.
    let err = check_strict(
        "mismatch.tlane",
        r#"
let a $= { id: str, text: str, score: float }
let b $= { id: str, text: str, label: str }
let merged $= [...a, ...b]
"#,
    )
    .unwrap_err();
    assert!(
        err.iter().any(|d| d.message.contains("multi-writer table 'merged'")
            && d.message.contains("missing: score")
            && d.message.contains("extra: label")),
        "expected mismatch error, got {err:?}"
    );

    // (a2) Incompatible column type on shared column fails strict check.
    let err_ty = check_strict(
        "mismatch_ty.tlane",
        r#"
let a $= { id: str, val: int }
let b $= { id: str, val: str }
let merged $= [...a, ...b]
"#,
    )
    .unwrap_err();
    assert!(
        err_ty
            .iter()
            .any(|d| d.message.contains("multi-writer table 'merged'") && d.message.contains("column 'val'")),
        "expected type mismatch error, got {err_ty:?}"
    );

    // (b1) Aligned sources pass strict check.
    assert!(
        check_strict(
            "aligned.tlane",
            r#"
let a $= { id: str, text: str, score: float }
let b $= { id: str, text: str, score: float }
let merged $= [...a, ...b]
"#,
        )
        .is_ok()
    );

    // (b2) Explicit `type` with optional `T?` allows source omitting optional field, rejects missing required field.
    assert!(
        check_strict(
            "explicit_opt.tlane",
            r#"
type Unified {
  id: str
  text: str
  note: str?
}
let a $= { id: str, text: str, note: str }
let b $= { id: str, text: str }
let merged $= Unified {
  from a
  from b
}
"#,
        )
        .is_ok()
    );
    let err_req = check_strict(
        "explicit_req.tlane",
        r#"
type Unified {
  id: str
  text: str
  score: float
}
let a $= { id: str, text: str, score: float }
let b $= { id: str, text: str }
let merged $= Unified {
  from a
  from b
}
"#,
    )
    .unwrap_err();
    assert!(
        err_req.iter().any(|d| d.message.contains("multi-writer table 'merged'")
            && d.message.contains("missing required field 'score'")),
        "expected missing required field error, got {err_req:?}"
    );
}

#[test]
fn op_hygiene_warnings_fire_on_bad_ops_and_stay_silent_on_clean_ops() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("bad_ops.py"),
        r#"
import functools
import sys
from dataclasses import dataclass
from functools import cache, lru_cache
from typing import TypedDict

@dataclass(frozen=True)
class BadDcResult:
    value: float
    status: str
    error: str | None

class BadTdResult(TypedDict):
    text: str
    status: str
    error: str

@cache
def _load_model() -> object:
    return object()

def op_with_helper_cache(x: str) -> BadDcResult:
    _ = _load_model()
    return BadDcResult(value=float(len(x)), status="ok", error=None)

@functools.lru_cache(maxsize=4)
def op_with_direct_lru(x: str) -> str:
    return x.upper()

def _hack_path() -> None:
    sys.path.insert(0, "/opt/vendor")

def op_with_sys_path(x: str) -> str:
    _hack_path()
    return x

def op_with_sys_modules(x: str) -> BadTdResult:
    sys.modules["fake_mod"] = None
    return {"text": x, "status": "ok", "error": ""}
"#,
    )
    .unwrap();

    let bad_tlane = dir.path().join("bad.tlane");
    std::fs::write(
        &bad_tlane,
        r#"
from python("./bad_ops.py") import op_with_helper_cache, op_with_direct_lru, op_with_sys_path, op_with_sys_modules, BadTdResult

type BadDcResult {
  text: str
  status: str
  error: str?
}
type BadTdResult {
  text: str
  status: str
  error: str
}

let items $= {
  id: str
  text: str
  a $= op_with_helper_cache(items.text)
  b $= op_with_direct_lru(items.text)
  c $= op_with_sys_path(items.text)
  d $= op_with_sys_modules(items.text)
}
let typed_ref $= BadTdResult
"#,
    )
    .unwrap();

    let (rep, errs) = crate::check::check_partial(&load_project(&bad_tlane).unwrap(), true);
    let err_msgs: Vec<&str> = errs.iter().map(|d| d.message.as_str()).collect();
    assert!(
        err_msgs.iter().any(|m| m.contains("type 'BadDcResult' embeds status/error/reason wrapper fields")),
        "expected hard error for BadDcResult, got {err_msgs:?}"
    );
    assert!(
        err_msgs.iter().any(|m| m.contains("type 'BadTdResult' embeds status/error/reason wrapper fields")),
        "expected hard error for BadTdResult, got {err_msgs:?}"
    );
    let msgs: Vec<&str> = rep.warnings.iter().map(|w| w.message.as_str()).collect();
    assert!(
        msgs.iter().any(|m| m.contains("op 'op_with_helper_cache' uses @cache/@lru_cache")),
        "expected helper @cache warning, got {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("op 'op_with_direct_lru' uses @cache/@lru_cache")),
        "expected direct @lru_cache warning, got {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("op 'op_with_sys_path' mutates sys.path/sys.modules")),
        "expected helper sys.path warning, got {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("op 'op_with_sys_modules' mutates sys.path/sys.modules")),
        "expected sys.modules warning, got {msgs:?}"
    );
    assert_eq!(
        msgs.iter().filter(|m| m.contains("record 'BadDcResult' embeds status/error fields")).count(),
        1,
        "expected exactly one BadDcResult warning, got {msgs:?}"
    );
    assert_eq!(
        msgs.iter().filter(|m| m.contains("record 'BadTdResult' embeds status/error fields")).count(),
        1,
        "expected exactly one BadTdResult warning, got {msgs:?}"
    );

    // Clean stateful op class + pure data records should emit none of these warnings.
    std::fs::write(
        dir.path().join("clean_ops.py"),
        r#"
from dataclasses import dataclass
from functools import cached_property

@dataclass(frozen=True)
class CleanScore:
    score: float
    status: str

class StatefulScorer:
    def __init__(self, model_id: str = "org/model") -> None:
        self.model_id = model_id

    @cached_property
    def tag(self) -> str:
        return self.model_id

    def __call__(self, text: str) -> CleanScore:
        # Comments mentioning @cache or sys.path.insert must be ignored.
        _note = "sys.modules['x'] @lru_cache"
        return CleanScore(score=float(len(text) + len(_note)), status=self.tag)
"#,
    )
    .unwrap();

    let clean_tlane = dir.path().join("clean.tlane");
    std::fs::write(
        &clean_tlane,
        r#"
from python("./clean_ops.py") import StatefulScorer

type CleanScore {
  score: float
  status: str
}

op scorer = StatefulScorer(model_id = "org/model")

let items $= {
  id: str
  text: str
  res $= scorer(items.text)
}
"#,
    )
    .unwrap();

    let clean_rep = check(&load_project(&clean_tlane).unwrap(), true).expect("clean check");
    let clean_msgs: Vec<&str> = clean_rep.warnings.iter().map(|w| w.message.as_str()).collect();
    assert!(clean_msgs.is_empty(), "expected no warnings on clean ops, got {clean_msgs:?}");
}

#[test]
fn strict_rejects_undeclared_python_op_types_and_ignores_sibling_types_py() {
    let dir = tempdir().unwrap();
    // Sibling types.py defines HandWritten — strict fg check must NOT auto-scrape it.
    std::fs::write(
        dir.path().join("types.py"),
        "from dataclasses import dataclass\n\n@dataclass(frozen=True)\nclass HandWritten:\n    val: float\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "from types import HandWritten\n\ndef score(x: list[HandWritten]) -> list[HandWritten]:\n    return x\n",
    )
    .unwrap();
    let bad = dir.path().join("bad.tlane");
    std::fs::write(
        &bad,
        "from python(\"./ops.py\") import score\n\nlet t $= {\n  x: str\n  y $= score(t.x)\n}\n",
    )
    .unwrap();
    let (_, diags) = crate::check::check_partial(&load_project(&bad).unwrap(), true);
    assert!(
        diags.iter().any(|d| d.message.contains("returns undeclared custom type 'HandWritten'")),
        "expected undeclared return type error, got {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.message.contains("parameter 'x' uses undeclared custom type 'HandWritten'")),
        "expected undeclared param type error, got {diags:?}"
    );

    let (_, diags_non_strict) = crate::check::check_partial(&load_project(&bad).unwrap(), false);
    assert!(
        diags_non_strict.iter().any(|d| d.message.contains("returns undeclared custom type 'HandWritten'")),
        "even --no-strict must reject undeclared custom types, got {diags_non_strict:?}"
    );

    // Declaring `type HandWritten { ... }` with >=2 fields in .tlane makes it pass.
    let good = dir.path().join("good.tlane");
    std::fs::write(
        &good,
        "from python(\"./ops.py\") import score\n\ntype HandWritten {\n  val: float\n  tag: str\n}\n\nlet t $= {\n  x: HandWritten\n  y $= score(t.x)\n}\n",
    )
    .unwrap();
    check(&load_project(&good).unwrap(), true).expect("declared .tlane type must pass strict check");

    // 1-field wrapper type is rejected.
    let one_field = dir.path().join("one_field.tlane");
    std::fs::write(
        &one_field,
        "from python(\"./ops.py\") import score\n\ntype HandWritten {\n  val: float\n}\n\nlet t $= {\n  x: HandWritten\n  y $= score(t.x)\n}\n",
    )
    .unwrap();
    let errs = check(&load_project(&one_field).unwrap(), true).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("has only 1 field")),
        "expected 1-field wrapper error, got {errs:?}"
    );
}

#[test]
fn type_nesting_depth_heavy_mix_and_disjoint_readers() {
    let dir = tempdir().unwrap();

    // 1. Depth 2 (Transcript -> list[Token]) is allowed; depth 3 (Outer -> Mid -> Leaf) is rejected.
    let deep = dir.path().join("deep.tlane");
    std::fs::write(
        &deep,
        r#"
type Leaf {
    x: int
    y: int
}
type Mid {
    a: str
    leaf: Leaf
}
type Outer {
    id: str
    mid: Mid
}
"#,
    )
    .unwrap();
    let errs = check(&load_project(&deep).unwrap(), true).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("type 'Outer' has nesting depth 3 (max 2)")),
        "expected depth-3 error, got {errs:?}"
    );

    let ok_d2 = dir.path().join("depth2.tlane");
    std::fs::write(
        &ok_d2,
        r#"
type Token {
    word: str
    start_s: float
}
type Transcript {
    text: str
    words: list[Token]
}
"#,
    )
    .unwrap();
    let rep = check(&load_project(&ok_d2).unwrap(), true).expect("depth-2 must pass");
    assert!(rep.warnings.is_empty(), "expected no warnings, got {:?}", rep.warnings);

    // 2. Heavy payload mixed with >=4 other fields warns; small pair does not.
    let heavy = dir.path().join("heavy.tlane");
    std::fs::write(
        &heavy,
        r#"
type SmallAudio {
    audio: path
    duration_s: float
}
type BloatedAudio {
    audio: path
    duration_s: float
    sample_rate: int
    speaker: str
    dogs: int
}
"#,
    )
    .unwrap();
    let rep = check(&load_project(&heavy).unwrap(), true).expect("heavy mix is a warning, not error");
    assert!(
        rep.warnings.iter().any(|w| w.message.contains("type 'BloatedAudio' mixes heavy payload")),
        "expected heavy-mix warning, got {:?}",
        rep.warnings
    );
    assert!(
        !rep.warnings.iter().any(|w| w.message.contains("SmallAudio")),
        "SmallAudio should not warn: {:?}",
        rep.warnings
    );

    // 3. Disjoint field readers across downstream views warn; overlapping readers do not.
    let disjoint = dir.path().join("disjoint.tlane");
    std::fs::write(
        &disjoint,
        r#"
type Everything {
    audio: str
    text: str
    dogs: int
}
let rows $= {
    id: str
    bundle: Everything
}
let only_audio = sql`SELECT rec._id, rec.bundle.audio AS a FROM ${rows} rec`
let only_dogs = sql`SELECT rec._id, rec.bundle.dogs AS d FROM ${rows} rec`
"#,
    )
    .unwrap();
    let rep = check(&load_project(&disjoint).unwrap(), true).expect("disjoint readers is a warning");
    assert!(
        rep.warnings.iter().any(|w| w
            .message
            .contains("column 'rows.bundle' (type 'Everything') has disjoint field readers")),
        "expected disjoint-reader warning, got {:?}",
        rep.warnings
    );

    let overlap = dir.path().join("overlap.tlane");
    std::fs::write(
        &overlap,
        r#"
type Metrics {
    wer: float
    cer: float
    words: int
}
let rows $= {
    id: str
    m: Metrics
}
let v1 = sql`SELECT rec._id, rec.m.wer AS w, rec.m.cer AS c FROM ${rows} rec`
let v2 = sql`SELECT rec._id, rec.m.wer AS w, rec.m.words AS n FROM ${rows} rec`
"#,
    )
    .unwrap();
    let rep = check(&load_project(&overlap).unwrap(), true).expect("overlapping readers must pass");
    assert!(
        !rep.warnings.iter().any(|w| w.message.contains("disjoint field readers")),
        "overlapping readers should not warn: {:?}",
        rep.warnings
    );
}
