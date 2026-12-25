use std::{
    fs,
    path::Path,
    process::{Command, Output},
};
use tempfile::{TempDir, tempdir};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn repo() -> TempDir {
    let temp = tempdir().unwrap();
    assert!(Command::new("git").args(["init", "-q"]).current_dir(temp.path()).status().unwrap().success());
    temp
}

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tl")).current_dir(dir).args(args).output().unwrap()
}

const VIEW: &str = r#"let requests=[{id:1, title:"🍋"}]
let scores=[{id:1, value:2}]
let view=sql`
  SELECT r.id, COALESCE(m.value, 0) AS value, -- why, FROM
         CASE WHEN m.id IS NULL THEN 'missing, WHEN' ELSE 'scored' END AS state
  FROM ${requests} r LEFT JOIN ${scores} m ON r.id=m.id
  WHERE m.value>0 LIMIT 5
`"#;

#[test]
fn language_guide_order_examples_compile_together() {
    let guide = include_str!("../../../docs/language.md");
    let example = |language: &str, marker: &str| {
        guide
            .split(&format!("```{language}\n"))
            .skip(1)
            .filter_map(|s| s.split_once("```").map(|(body, _)| body))
            .find(|body| body.contains(marker))
            .unwrap_or_else(|| panic!("missing guide example for {marker}"))
    };
    let mut repo = InMemoryVfs::default();
    let mut source = String::from("from \"ops.py\" import calculate, add, reconcile\n");
    for marker in ["type Order {", "external orders:", "let previous = orders", "let balances = reconcile"] {
        source.push_str(example("tlane", marker));
    }
    repo.add("main.tlane", source);
    repo.add(
        "ops.py",
        format!(
            "{}\ndef calculate(x:float)->float: return x*0.1\ndef add(x:float,y:float)->float: return x+y\n",
            example("python", "def reconcile(")
        ),
    );
    for (name, data) in tl_lang::generate(&repo).unwrap() {
        repo.add(&name, data);
    }
    let check = Frontend::new(tl_sql::validate_view).check(&repo).unwrap();
    assert!(check.diagnostics.is_empty(), "{:?}", check.diagnostics);
    let tables = check.compilation.unwrap().names.tables;
    let fields = &tables["main.tlane:balances"].schema;
    assert_eq!(fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["user_id", "value"]);
}

#[test]
fn sql_semantics_warnings_and_formatting_preserve_identity() {
    let mut v = InMemoryVfs::default();
    v.add("main.tlane", VIEW);
    let mut compiler = Frontend::new(tl_sql::validate_view);
    let checked = compiler.check(&v).unwrap();
    let warnings = &checked.diagnostics;
    assert_eq!(warnings.iter().filter(|d| d.code == "short-sql-alias").count(), 2, "{warnings:?}");
    assert!(warnings.iter().any(|d| d.code == "filtered-left-join"));
    assert!(warnings.iter().any(|d| d.code == "unordered-limit"));
    let pretty = tl_syntax::format(VIEW).unwrap();
    assert_eq!(tl_syntax::format(&pretty).unwrap(), pretty);
    assert!(pretty.contains("  SELECT\n    r.id,\n    COALESCE(m.value, 0) AS value,"));
    assert!(pretty.contains("-- why, FROM"));
    assert!(pretty.contains(
        "CASE\n      WHEN m.id IS NULL THEN 'missing, WHEN'\n      ELSE 'scored'\n    END AS state"
    ));
    assert!(pretty.contains("\n  LEFT JOIN ${scores} m\n    ON"));
    v.add("main.tlane", pretty);
    let result = compiler.compile(&v).unwrap();
    assert_eq!(
        result.graph.nodes.keys().collect::<Vec<_>>(),
        checked.compilation.unwrap().graph.nodes.keys().collect::<Vec<_>>()
    );
    for predicate in ["m.id IS NULL", "m.id IS NULL OR m.value>0", "COALESCE(m.value, 10)>0"] {
        v.add("main.tlane", VIEW.replace("m.value>0 LIMIT 5", &format!("{predicate} ORDER BY r.id LIMIT 5")));
        let r = compiler.check(&v).unwrap();
        assert!(r.compilation.is_some(), "{:?}", r.diagnostics);
        assert!(r.diagnostics.iter().all(|d| d.code == "short-sql-alias"), "{:?}", r.diagnostics);
    }
}

#[test]
fn validate_whole_query_and_hide_metadata() {
    let mut v = InMemoryVfs::default();
    let mut compiler = Frontend::new(tl_sql::validate_view);
    for q in [
        "SELECT nonexistent(value) FROM ${a}",
        "SELECT value FROM ${a} WHERE bad(value)",
        "SELECT SUM(value) AS total,value FROM ${a}",
        "SELECT value AS x, value AS x FROM ${a}",
        "SELECT value FROM ${a} UNION ALL SELECT value FROM ${a}",
    ] {
        v.add("main.tlane", format!("let a=[1] let b=sql`{q}`"));
        assert!(compiler.compile(&v).is_err(), "{q}");
    }
    for q in ["SELECT * FROM ${a} WHERE _pos>0", "SELECT foo.*, foo._source AS origin FROM ${a} foo"] {
        v.add("main.tlane", format!("let a=[1] let b=sql`{q}`"));
        let r = compiler.compile(&v).unwrap();
        let fields = &r.names.tables["main.tlane:b"].schema;
        assert!(fields.iter().all(|f| !f.name.starts_with('_')), "{fields:?}");
    }
}

#[test]
fn check_is_read_only_and_ci_can_deny_or_suppress_advice() {
    let repo = repo();
    let dir = repo.path();
    fs::write(dir.join(".gitignore"), "ignored.tlane\n").unwrap();
    fs::write(dir.join("ignored.tlane"), "not a pipeline").unwrap();
    fs::write(dir.join("main.tlane"), VIEW).unwrap();
    let checked = cli(dir, &["check", "--json"]);
    assert!(checked.status.success(), "{}", String::from_utf8_lossy(&checked.stdout));
    let json: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(json["diagnostics"].as_array().unwrap().len(), 4);
    assert!(!cli(dir, &["check", "--deny-warnings"]).status.success());
    assert!(
        cli(
            dir,
            &["check", "--deny-warnings", "--allow", "short-sql-alias,unordered-limit,filtered-left-join"]
        )
        .status
        .success()
    );
    assert!(!cli(dir, &["fmt", "--check"]).status.success());
    assert_eq!(fs::read_to_string(dir.join("main.tlane")).unwrap(), VIEW);
    assert!(cli(dir, &["fmt"]).status.success());
    assert!(cli(dir, &["fmt", "--check"]).status.success());
    assert!(!dir.join("tl.lock").exists());
    fs::write(dir.join("unrelated.tlane"), "let x=missing").unwrap();
    assert!(!cli(dir, &["check"]).status.success());
}

#[test]
fn closing_the_json_pipe_preserves_the_check_exit_status() {
    let repo = repo();
    for (source, code) in [("let x=[1]", 0), ("let x=oops", 1)] {
        fs::write(repo.path().join("main.tlane"), source).unwrap();
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let result = Command::new(env!("CARGO_BIN_EXE_tl"))
            .current_dir(repo.path())
            .args(["check", "--json"])
            .stdout(writer)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(code), "{}", String::from_utf8_lossy(&result.stderr));
    }
}

#[test]
fn explicit_writes_then_recheck() {
    let repo = repo();
    let dir = repo.path();
    fs::write(dir.join("main.tlane"), "type Embedding { vector:list[float] } external e:Embedding").unwrap();
    assert!(!cli(dir, &["check"]).status.success());
    assert!(!cli(dir, &["check", "--locked", "--codegen", "--update-lock"]).status.success());
    assert!(!dir.join("ops").exists());
    let o = cli(dir, &["check", "--codegen", "--update-lock"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(dir.join("ops/_types.py").is_file());
    assert!(cli(dir, &["--locked", "check"]).status.success());
    fs::write(dir.join("ops/_types.py"), "# stale").unwrap();
    assert!(!cli(dir, &["check"]).status.success());
}

#[cfg(unix)]
#[test]
fn refuse_outside_symlink() {
    let outside = tempdir().unwrap();
    let repo = repo();
    let dir = repo.path();
    let file = outside.path().join("main.tlane");
    fs::write(&file, "let x=1").unwrap();
    std::os::unix::fs::symlink(&file, dir.join("a.tlane")).unwrap();
    assert!(!cli(dir, &["check"]).status.success());
    assert!(!cli(dir, &["fmt"]).status.success());
    assert_eq!(fs::read_to_string(&file).unwrap(), "let x=1");
}

#[test]
fn direct_and_computed_columns_have_expected_types() {
    use tl_graph::TypeSpec::{self, *};
    let mut v = InMemoryVfs::default();
    v.add(
        "main.tlane",
        r#"external source: { id:int payload:blob audio:bytes data:tensor[f32,4] }
        let items=[{id:1, title:"one"}]
        let q=sql`SELECT source.*, words.title, source.id + 0.5 AS score, source.id > 3 AS valid
             FROM ${source} source LEFT JOIN ${items} words ON source.id=words.id`"#,
    );
    let result = Frontend::new(tl_sql::validate_view).compile(&v).unwrap();
    let types: Vec<TypeSpec> =
        result.names.tables["main.tlane:q"].schema.iter().map(|f| f.ty.clone()).collect();
    assert_eq!(
        types,
        vec![Int, Blob, Bytes, Tensor(vec!["f32".into(), "4".into()]), Nullable(Box::new(Str)), Float, Bool]
    );
}

#[test]
fn disjoint_heavy_record_reads_and_temp_columns() {
    let mut v = InMemoryVfs::default();
    v.add("ops.py", "def f(x:int)->int: return x\n");
    v.add(
        "main.tlane",
        r#"from "ops.py" import f
        external src: { id:int payload:bytes }
        let stored=sql`SELECT * FROM ${src}`
        let a=sql`SELECT payload FROM ${stored}`
        let b=sql`SELECT id FROM ${stored}`
        let ext=b extend {temp dead=f(b.id)}"#,
    );
    let r = Frontend::new(tl_sql::validate_view).check(&v).unwrap();
    assert!(r.compilation.is_some(), "{:?}", r.diagnostics);
    assert!(r.diagnostics.iter().any(|d| d.code == "unused-temp"));
    assert!(r.diagnostics.iter().any(|d| d.code == "disjoint-record-reads"), "{:?}", r.diagnostics);
}

#[test]
fn unknown_suppression_identifies_the_bad_code_before_explicit_writes() {
    let dir = repo();
    fs::write(dir.path().join("schema.tlane"), "type Raw { x:int }").unwrap();
    let output = cli(dir.path(), &["check", "--codegen", "--allow", "worker-cache,never-a-warning"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains("--allow") && message.contains("never-a-warning"), "{message}");
    assert!(!dir.path().join("ops/_types.py").exists());
    for name in ["/private/user", "token=abc", "line\nforged", "\x1b[2J"] {
        let output = cli(dir.path(), &["check", "--allow", name]);
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stderr, b"error: unknown warning in --allow\n");
    }
}
