use crate::ast::{Expr, Item, SqlPart};
use crate::parser::parse;
use crate::resolve::{Error, load_project, resolve_file};
use std::path::Path;
use tempfile::tempdir;

#[test]
fn resolve_module_and_glob_imports() {
    let dir = tempdir().unwrap();
    let models = dir.path().join("models");
    std::fs::create_dir_all(&models).unwrap();

    std::fs::write(dir.path().join("proxies.lane"), "let proxies $= { id: str }\n").unwrap();
    std::fs::write(models.join("arch1.lane"), "let metrics $= { from proxies }\n").unwrap();
    std::fs::write(models.join("arch2.lane"), "let metrics $= { from proxies }\n").unwrap();
    let entry = dir.path().join("main.lane");
    std::fs::write(
        &entry,
        r#"
import ./proxies
import ./models/* as models

let all_metrics $= {
  from models.*.metrics
}
"#,
    )
    .unwrap();

    let resolved = load_project(&entry).unwrap();
    assert_eq!(resolved.files.len(), 4);

    let all_metrics = resolved
        .items
        .iter()
        .find_map(|it| match it {
            Item::Let { pat, value: Expr::TableBlock(tb, _), .. } if pat.bound_names() == ["all_metrics"] => {
                Some(tb)
            }
            _ => None,
        })
        .expect("all_metrics table");
    let src_names: Vec<&str> = all_metrics
        .sources
        .iter()
        .filter_map(|s| match &s.expr {
            Expr::Ident(n, _) => Some(n.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(src_names, vec!["models.arch1.metrics", "models.arch2.metrics"]);

    let pos = |n: &str| resolved.order.iter().position(|x| x == n).unwrap();
    assert!(pos("proxies") < pos("models.arch1.metrics"));
    assert!(pos("models.arch1.metrics") < pos("all_metrics"));
    assert!(pos("models.arch2.metrics") < pos("all_metrics"));
}

#[test]
fn detect_circular_module_import() {
    let dir = tempdir().unwrap();
    let a = dir.path().join("a.lane");
    let b = dir.path().join("b.lane");
    std::fs::write(&a, "import ./b\nlet x $= { id: str }\n").unwrap();
    std::fs::write(&b, "import ./a\nlet y $= { id: str }\n").unwrap();

    let err = load_project(&a).unwrap_err();
    assert!(matches!(err, Error::ImportCycle(_)), "expected ImportCycle, got {err:?}");
}

#[test]
fn expand_fn_graph_group_and_sql_snippets() {
    let src = r#"
let norm = sql`lower(trim(text))`
fn comparison_sql(src, group_col) {
  return sql`SELECT ${group_col} AS _id, ${norm} AS txt FROM ${src}`
}

fn enrich(src) {
  let out $= {
    from extract(src.body)
    score $= score_clip(out.audio)
  }
  let report $= build_report(stream(out))
  return (out, report)
}

let us_videos $= { id: str }
let (us_out, us_report) = enrich(us_videos)
let cmp $= comparison_sql(us_out, sql`model`)
"#;
    let resolved = resolve_file(parse(src).unwrap()).unwrap();

    // Graph group expanded into `us_out` and `us_report`
    let has_us_out = resolved
        .items
        .iter()
        .any(|it| matches!(it, Item::Let { pat, .. } if pat.bound_names() == ["us_out"]));
    let has_us_report = resolved
        .items
        .iter()
        .any(|it| matches!(it, Item::Let { pat, .. } if pat.bound_names() == ["us_report"]));
    assert!(has_us_out && has_us_report);

    // SQL snippet `${norm}` and param `${group_col}` both inlined into `cmp`
    let cmp_sql = resolved
        .items
        .iter()
        .find_map(|it| match it {
            Item::Let { pat, value: Expr::Sql { parts, .. }, .. } if pat.bound_names() == ["cmp"] => {
                Some(parts)
            }
            _ => None,
        })
        .expect("cmp sql");
    let rendered_text: String = cmp_sql
        .iter()
        .filter_map(|p| match p {
            SqlPart::Text(t) => Some(t.as_str()),
            _ => None,
        })
        .collect();
    assert!(rendered_text.contains("model"), "expected model in {rendered_text}");
    assert!(rendered_text.contains("lower(trim(text))"), "expected norm in {rendered_text}");
}

#[test]
fn acyclic_cross_block_column_dag() {
    let src = r#"
let raw_docs $= { id: str text: str }
let docs $= {
  from raw_docs
  tokens $= tokenize(docs.text, vocab = vocab)
}
let vocab $= build_vocab(stream(docs.text))
"#;
    let resolved = resolve_file(parse(src).unwrap()).unwrap();
    let pos = |n: &str| resolved.order.iter().position(|x| x == n).unwrap();
    assert!(pos("raw_docs") < pos("docs"));
    assert!(pos("docs") < pos("docs.text"));
    assert!(pos("docs.text") < pos("vocab"));
    assert!(pos("vocab") < pos("docs.tokens"));
}

#[test]
fn cycle_outside_loop_is_rejected_and_inside_loop_is_allowed() {
    let cyclic = r#"
let a $= {
  from b
}
let b $= {
  from a
}
"#;
    let err = resolve_file(parse(cyclic).unwrap()).unwrap_err();
    assert!(matches!(err, Error::Cycle(_)), "expected Cycle, got {err:?}");

    let col_cyclic = r#"
let t $= {
  id: str
  a $= f(t.b)
  b $= g(t.a)
}
"#;
    let err2 = resolve_file(parse(col_cyclic).unwrap()).unwrap_err();
    assert!(matches!(err2, Error::Cycle(_)), "expected column Cycle, got {err2:?}");

    let with_loop = r#"
let seed $= { id: str }
let al = loop {
  let preds = {
    from seed
    y = predict(preds.text, model = model)
  }
  let model $= train(stream(preds))
  return model
}
"#;
    let resolved = resolve_file(parse(with_loop).unwrap()).unwrap();
    let pos = |n: &str| resolved.order.iter().position(|x| x == n).unwrap();
    assert!(pos("seed") < pos("al"));
}

#[test]
fn resolve_real_world_active_learning_and_clearing_pipelines() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap();
    for rel in [
        "examples/pipelines/round3/pipeline1_active_learning_loop.tlane",
        "examples/pipelines/round3/pipeline1_sql_clearing.tlane",
        "examples/pipelines/round2/p1_clinical_pk_screening.tlane",
    ] {
        let p = repo_root.join(rel);
        let res = load_project(&p).unwrap_or_else(|e| panic!("failed to resolve {rel}: {e}"));
        assert!(!res.order.is_empty());
    }
}

#[test]
fn sql_views_are_not_inlined_into_dollar_interpolation() {
    let src = r#"
let base $= { id: str x: int }
let v1 $= sql`SELECT id, x FROM ${base}`
let v2 = sql`WITH cte AS (SELECT id FROM ${base}) SELECT * FROM cte`
let expr_snip = sql`x + 1`
let q $= sql`SELECT id, ${expr_snip} AS y FROM ${v1} JOIN ${v2} ON ${v1}.id = ${v2}.id`
"#;
    let resolved = resolve_file(parse(src).unwrap()).unwrap();
    let q_parts = resolved
        .items
        .iter()
        .find_map(|it| match it {
            Item::Let { pat, value: Expr::Sql { parts, .. }, .. } if pat.bound_names() == ["q"] => {
                Some(parts)
            }
            _ => None,
        })
        .expect("q sql");
    let has_ident =
        |name: &str| q_parts.iter().any(|p| matches!(p, SqlPart::Interp(Expr::Ident(n, _)) if n == name));
    assert!(has_ident("v1"), "stored SELECT view must remain a view reference: {q_parts:?}");
    assert!(has_ident("v2"), "ephemeral WITH view must remain a view reference: {q_parts:?}");
    let text: String = q_parts
        .iter()
        .filter_map(|p| match p {
            SqlPart::Text(t) => Some(t.as_str()),
            _ => None,
        })
        .collect();
    assert!(text.contains("x + 1"), "ephemeral expression snippet should inline: {text}");
    assert!(!text.contains("SELECT id, x FROM"), "SELECT view must not be textually pasted: {text}");
    assert!(!text.contains("WITH cte"), "WITH view must not be textually pasted: {text}");
}
