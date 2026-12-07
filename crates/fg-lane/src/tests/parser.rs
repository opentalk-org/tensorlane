use crate::ast::{Expr, Item, Lit, Pattern, SqlPart, Tier, TypeExpr};
use crate::lexer::{TokenKind, lex};
use crate::parser::parse;
use std::path::{Path, PathBuf};

#[test]
fn lex_spans_durations_sizes_and_comments() {
    let src = "// line\n# hash\n/* block\ncomment */ 200ms 30s 10m 2h 512MB 24GB";
    let toks = lex(src).unwrap();
    let kinds: Vec<_> = toks.iter().map(|t| &t.kind).collect();
    assert_eq!(
        kinds,
        vec![
            &TokenKind::DurationMs(200),
            &TokenKind::DurationMs(30_000),
            &TokenKind::DurationMs(600_000),
            &TokenKind::DurationMs(7_200_000),
            &TokenKind::SizeBytes(512 * 1024 * 1024),
            &TokenKind::SizeBytes(24 * 1024 * 1024 * 1024),
            &TokenKind::Eof,
        ]
    );
    assert_eq!(toks[0].span.line, 4);
    assert_eq!(toks[0].span.col, 12);
}

#[test]
fn parse_header_imports_and_tables() {
    let src = r#"
project("ultradata", store = env("FG_STORE", default = "s3://bucket/ultradata"))
from python("github:tensorlane/utils@v1.4.0") import fetch_file, Embedder
from python("./ops/v2.py") import (
    flag_v2 as flag_anomaly,
)
import ./proxies
import ./models/* as models

let upstream $= {
  id: str
  audio: blob?
  tags: list[str]
}

let videos $~= {
  from[key = "vid"] search(queries.query)
  from models.*.metrics
  audio = download(videos.url)
  (text, lang) $= transcribe(videos.audio)
  summary: str $= summarize_one(videos.text)
  packed = pack([videos.title, videos.text], { src = videos.url })
}
"#;
    let file = parse(src).unwrap();
    assert_eq!(file.items.len(), 7);
    assert!(matches!(&file.items[0], Item::Project { name, .. } if name == "ultradata"));
    assert!(
        matches!(&file.items[3], Item::ModImport { path, glob: false, alias: None, .. } if path == "./proxies")
    );
    assert!(
        matches!(&file.items[4], Item::ModImport { path, glob: true, alias: Some(a), .. } if path == "./models" && a == "models")
    );

    if let Item::Let { tier, value: Expr::TableBlock(tb, _), .. } = &file.items[5] {
        assert_eq!(*tier, Tier::Stored);
        assert_eq!(tb.fields.len(), 3);
        assert_eq!(tb.fields[1].ty, TypeExpr::Optional(Box::new(TypeExpr::Named("blob".into()))));
        assert_eq!(tb.fields[2].ty, TypeExpr::List(Box::new(TypeExpr::Named("str".into()))));
    } else {
        panic!("expected upstream table block");
    }

    if let Item::Let { tier, value: Expr::TableBlock(tb, _), .. } = &file.items[6] {
        assert_eq!(*tier, Tier::DiskCached);
        assert_eq!(tb.sources.len(), 2);
        assert!(tb.sources[0].key.is_some());
        assert_eq!(tb.columns.len(), 4);
        assert!(matches!(&tb.columns[1].pat, Pattern::Tuple(ps, _) if ps.len() == 2));
        assert!(matches!(&tb.columns[2].pat, Pattern::Typed { name, .. } if name == "summary"));
    } else {
        panic!("expected videos table block");
    }
}

#[test]
fn parse_sql_chained_calls_loop_actor_and_deploy() {
    let src = r#"
let diff = sql(min_val = 10)`
  SELECT 'v1' AS ver, value FROM ${mv_metrics@"ctc-v14b"}
  UNION ALL
  SELECT 'curr' AS ver, value FROM ${mv_metrics}
`
let res ~= Embedder(device = "cuda")(docs.text)
let split = route_events(stream(live, by = "user_id"))
let metrics $~= { from split[Metric] }
let stats $= split.return
let al = loop {
  let m $= train(stream(labeled))
  return m
}
let reranker = actor RerankService(model = al.m)

tune embed(batch = Batch(max_items = 64, wait = 50ms), retries = 3, timeout = 30s)
tune [clean, normalize](retries = 2)
storage chunks(store = "s3://bucket/chunks", index = ["chunk_id"])
worker gpu_pool(ops = [embed, enrich.*, al.*], ram = 24GB, count = 2)
run repair(chunks.emb, refresh = { embed = failed_rows })
"#;
    let file = parse(src).unwrap();
    assert_eq!(file.items.len(), 12);

    if let Item::Let { value: Expr::Sql { params, parts, .. }, .. } = &file.items[0] {
        assert_eq!(params.len(), 1);
        let has_version_at = parts
            .iter()
            .any(|p| matches!(p, SqlPart::Interp(Expr::VersionAt { tag, .. }) if tag == "ctc-v14b"));
        assert!(has_version_at, "expected VersionAt inside SQL interpolation");
    } else {
        panic!("expected SQL expr");
    }

    if let Item::Let { tier, value: Expr::Call { callee, .. }, .. } = &file.items[1] {
        assert_eq!(*tier, Tier::Cached);
        assert!(matches!(callee.as_ref(), Expr::Call { .. }), "expected chained call");
    } else {
        panic!("expected chained call");
    }

    assert!(matches!(&file.items[6], Item::Let { value: Expr::Actor { .. }, .. }));
    assert!(matches!(&file.items[8], Item::Tune { targets, .. } if targets.len() == 2));
}

#[test]
fn parse_error_reports_line_and_col() {
    let err = parse("let x $= 1 +\n  @").unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("2:3"), "unexpected error message: {msg}");
}

#[test]
fn parse_all_real_world_lane_files() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap();
    let mut lane_files = Vec::new();
    collect_lane_files(&repo_root.join("examples/pipelines"), &mut lane_files);
    for extra in ["tts-benchmark/lane", "ultradata"] {
        let p = repo_root.join(extra);
        if p.exists() {
            collect_lane_files(&p, &mut lane_files);
        }
    }
    lane_files.sort();
    assert!(
        lane_files.len() >= 36,
        "expected at least 36 .lane files under examples/pipelines, found {}",
        lane_files.len()
    );

    let mut failures = Vec::new();
    for path in &lane_files {
        let src = std::fs::read_to_string(path).unwrap();
        if let Err(err) = parse(&src) {
            failures.push(format!("{}: {err}", path.display()));
        }
    }
    assert!(
        failures.is_empty(),
        "failed to parse {} of {} .lane files:\n{}",
        failures.len(),
        lane_files.len(),
        failures.join("\n")
    );
}

#[test]
fn parse_negative_literals_and_list_sources() {
    let src = r#"
let adj $= {
  from [
    { id = "A", delta = -5000, ratio = -0.25 },
  ]
}
"#;
    let file = parse(src).unwrap();
    let Item::Let { value: Expr::TableBlock(tb, _), .. } = &file.items[0] else {
        panic!("expected table block");
    };
    let Expr::List(rows, _) = &tb.sources[0].expr else { panic!("expected list") };
    let Expr::Record(fields, _) = &rows[0] else { panic!("expected record") };
    assert!(matches!(fields[1].1, Expr::Lit(Lit::Int(-5000), _)));
    assert!(matches!(fields[2].1, Expr::Lit(Lit::Float(v), _) if (v + 0.25).abs() < 1e-9));
}

#[test]
fn lex_and_parse_all_tier_sigils_and_reject_star_eq() {
    let src = "let a = 1\nlet b ~= 2\nlet c $= 3\nlet d $~= 4\n";
    let toks = lex(src).unwrap();
    let sigils: Vec<_> = toks
        .iter()
        .map(|t| &t.kind)
        .filter(|k| {
            matches!(k, TokenKind::Eq | TokenKind::TildeEq | TokenKind::DollarEq | TokenKind::DollarTildeEq)
        })
        .collect();
    assert_eq!(
        sigils,
        vec![&TokenKind::Eq, &TokenKind::TildeEq, &TokenKind::DollarEq, &TokenKind::DollarTildeEq]
    );
    let file = parse(src).unwrap();
    let tiers: Vec<Tier> = file
        .items
        .iter()
        .map(|it| match it {
            Item::Let { tier, .. } => *tier,
            _ => panic!("expected let"),
        })
        .collect();
    assert_eq!(tiers, vec![Tier::Ephemeral, Tier::Cached, Tier::Stored, Tier::DiskCached]);
    assert!(parse("let bad *= { id: str }").is_err(), "*= must no longer parse as a tier sigil");
}

fn collect_lane_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_lane_files(&p, out);
        } else if matches!(p.extension().and_then(|s| s.to_str()), Some("tlane" | "lane")) {
            out.push(p);
        }
    }
}
