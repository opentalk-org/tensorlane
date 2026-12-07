use crate::check::check;
use crate::lower::{lower, lower_with_project};
use crate::names::{ResolvedTarget, resolve_target};
use crate::parser::parse;
use crate::resolve::{load_project, resolve_file};
use crate::tvar::TvarBindings;
use fg_logic::ir::{Name, Target};
use std::fs;
use tempfile::TempDir;

#[test]
fn hf_and_yt_both_define_clips_without_collision() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("sources")).unwrap();
    fs::write(
        root.join("sources/hf.tlane"),
        "type Clip { id: str\n text: str }\nlet clips $= Clip { id: str\n text: str }\n",
    )
    .unwrap();
    fs::write(
        root.join("sources/yt.tlane"),
        "type Clip { id: str\n text: str }\nlet clips $= Clip { id: str\n text: str }\n",
    )
    .unwrap();
    fs::write(
        root.join("pipeline.tlane"),
        "import \"./sources/hf.tlane\" as hf\n\
         import \"./sources/yt.tlane\" as yt\n\
         let all_clips $= [...hf.clips, ...yt.clips]\n",
    )
    .unwrap();
    fs::write(
        root.join("dev.trun"),
        "project(\"ultradata\")\nimport \"./pipeline.tlane\"\nrun all(all_clips)\n",
    )
    .unwrap();

    let resolved = load_project(&root.join("dev.trun")).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);

    assert_eq!(lowered.table_names.get("hf.clips").map(String::as_str), Some("ultradata.hf.clips"));
    assert_eq!(lowered.table_names.get("yt.clips").map(String::as_str), Some("ultradata.yt.clips"));
    assert_eq!(
        lowered.table_names.get("all_clips").map(String::as_str),
        Some("ultradata.pipeline.all_clips")
    );
    assert!(lowered.graph.nodes.contains_key(&Name::Writer {
        table: "ultradata.pipeline.all_clips".into(),
        source: "ultradata.hf.clips".into(),
    }));
    assert!(lowered.graph.nodes.contains_key(&Name::Writer {
        table: "ultradata.pipeline.all_clips".into(),
        source: "ultradata.yt.clips".into(),
    }));
}

#[test]
fn explicit_namespace_overrides_file_stem_and_is_file_move_safe() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("prep_v2.tlane"),
        "namespace prep\ntype Row { id: str, val: int }\nlet docs $= Row { id: str, val: int }\n",
    )
    .unwrap();
    let resolved = load_project(&root.join("prep_v2.tlane")).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower_with_project(&resolved, &report, &TvarBindings::default(), Some("demo"));
    assert_eq!(lowered.table_names.get("docs").map(String::as_str), Some("demo.prep.docs"));
}

#[test]
fn guard1_rejects_duplicate_global_table_name_across_files() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("a")).unwrap();
    fs::create_dir_all(root.join("b")).unwrap();
    fs::write(root.join("a/hf.tlane"), "let clips $= { id: str }\n").unwrap();
    fs::write(root.join("b/hf.tlane"), "let clips $= { id: str }\n").unwrap();
    fs::write(
        root.join("pipeline.tlane"),
        "import \"./a/hf.tlane\" as a_hf\n\
         import \"./b/hf.tlane\" as b_hf\n\
         let all $= [...a_hf.clips, ...b_hf.clips]\n",
    )
    .unwrap();

    let resolved = load_project(&root.join("pipeline.tlane")).unwrap();
    let err = check(&resolved, false).unwrap_err();
    assert!(
        err.iter().any(|d| d.message.contains("duplicate global table name 'hf.clips'")),
        "expected Guard #1 collision error, got: {err:?}"
    );
}

#[test]
fn guard1_rejects_duplicate_namespace_in_same_file_and_namespace_in_trun() {
    let f = parse("namespace a\nnamespace b\nlet t $= { id: str }\n").unwrap();
    let r = resolve_file(f).unwrap();
    assert!(r.diags.iter().any(|d| d.message.contains("duplicate 'namespace'")));

    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("bad.trun"), "namespace nope\nproject(\"p\")\n").unwrap();
    let r2 = load_project(&dir.path().join("bad.trun")).unwrap();
    assert!(r2.diags.iter().any(|d| d.message.contains("'namespace' is only allowed in .tlane")));
}

#[test]
fn sql_view_quotes_dotted_global_table_names_and_resolve_target_works() {
    let f = parse(
        "namespace prep\n\
         let docs $= { id: str, score: int }\n\
         let top $= sql`SELECT rec.id FROM ${docs} rec WHERE rec.score > 5`\n",
    )
    .unwrap();
    let r = resolve_file(f).unwrap();
    let rep = check(&r, true).unwrap();
    let low = lower_with_project(&r, &rep, &TvarBindings::default(), Some("proj"));
    let Some(fg_logic::ir::Node::View { sql, .. }) = low.graph.nodes.get(&Name::View("proj.prep.top".into()))
    else {
        panic!("expected view proj.prep.top, got: {:?}", low.graph.nodes.keys().collect::<Vec<_>>());
    };
    assert!(sql.contains("\"proj.prep.docs\""), "expected quoted global name in SQL: {sql}");

    assert_eq!(
        resolve_target(&low, "docs"),
        ResolvedTarget::Targets([Target::Table("proj.prep.docs".into())].into())
    );
    assert_eq!(
        resolve_target(&low, "proj.prep.docs"),
        ResolvedTarget::Targets([Target::Table("proj.prep.docs".into())].into())
    );
    assert_eq!(
        resolve_target(&low, "docs.score"),
        ResolvedTarget::Targets(
            [Target::Column { table: "proj.prep.docs".into(), column: "score".into() }].into()
        )
    );
    assert_eq!(
        resolve_target(&low, "proj.prep.docs.score"),
        ResolvedTarget::Targets(
            [Target::Column { table: "proj.prep.docs".into(), column: "score".into() }].into()
        )
    );
}
