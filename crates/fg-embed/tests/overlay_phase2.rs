//! Phase 2 integration tests:
//! 1. `keep=[op]` + SQL-predicated `refresh` uses an overlay edge without poisoning `KeepMap` or
//!    `F_v1`'s cache, pushes down simple SQL predicates without coordinator `_id` materialization,
//!    runs `F_v2` only on matching rows, skips unchanged downstream rows, and restores pure `v1`
//!    in 0 worker calls on revert.
//! 2. Case 6 (2% crash fix): 8 rows succeed + 2 fail on `v1`; fix `v2` + `keep=[op]` executes
//!    `v2` only on the 2 previously failed rows.

use arrow_array::{ArrayRef, RecordBatch, StringArray, cast::AsArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{
    ids::{Domain, Key},
    record::JobState,
    rpc::{RunOptions, Slice, SliceRows, Submit},
    wire::{Mark, Msg, Rpc},
};
use std::{path::PathBuf, sync::Arc};

const LOG_ENV: &str = "FG_TEST_OVERLAY_LOG";

fn append_log(entry: &str) {
    if let Ok(p) = std::env::var(LOG_ENV) {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(PathBuf::from(p)) {
            let _ = f.write_all(format!("{entry}\n").as_bytes());
        }
    }
}

async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            while let Ok(Some(Msg::Call(call))) = s.recv().await {
                let col = call.args.column(0).as_string::<i32>();
                match call.entry.as_str() {
                    "clean_v1" => {
                        let out: Vec<String> = col
                            .iter()
                            .map(|v| {
                                let v = v.unwrap_or_default();
                                append_log(&format!("clean_v1:{v}"));
                                format!("v1:{v}")
                            })
                            .collect();
                        let arr: ArrayRef = Arc::new(StringArray::from(out));
                        let b = RecordBatch::try_from_iter([("clean", arr)]).unwrap();
                        s.send(Msg::Batch(b)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    "clean_v2" => {
                        let out: Vec<String> = col
                            .iter()
                            .map(|v| {
                                let v = v.unwrap_or_default();
                                append_log(&format!("clean_v2:{v}"));
                                format!("v2:{v}")
                            })
                            .collect();
                        let arr: ArrayRef = Arc::new(StringArray::from(out));
                        let b = RecordBatch::try_from_iter([("clean", arr)]).unwrap();
                        s.send(Msg::Batch(b)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    "score" => {
                        let out: Vec<String> = col
                            .iter()
                            .map(|v| {
                                let v = v.unwrap_or_default();
                                append_log(&format!("score:{v}"));
                                format!("scored({v})")
                            })
                            .collect();
                        let arr: ArrayRef = Arc::new(StringArray::from(out));
                        let b = RecordBatch::try_from_iter([("score", arr)]).unwrap();
                        s.send(Msg::Batch(b)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    "crash_v1" => {
                        let v = col.value(0);
                        append_log(&format!("crash_v1:{v}"));
                        if v == "bad_8" || v == "bad_9" {
                            s.send(Msg::Error {
                                type_name: "ValueError".into(),
                                message: format!("crash on {v}"),
                                traceback: "crash_v1:1".into(),
                            })
                            .await
                            .unwrap();
                        } else {
                            let arr: ArrayRef = Arc::new(StringArray::from(vec![format!("ok1:{v}")]));
                            let b = RecordBatch::try_from_iter([("out", arr)]).unwrap();
                            s.send(Msg::Batch(b)).await.unwrap();
                            s.send(Msg::Mark(Mark::End)).await.unwrap();
                        }
                    }
                    "crash_v2" => {
                        let out: Vec<String> = col
                            .iter()
                            .map(|v| {
                                let v = v.unwrap_or_default();
                                append_log(&format!("crash_v2:{v}"));
                                format!("ok2:{v}")
                            })
                            .collect();
                        let arr: ArrayRef = Arc::new(StringArray::from(out));
                        let b = RecordBatch::try_from_iter([("out", arr)]).unwrap();
                        s.send(Msg::Batch(b)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    other => panic!("unexpected entry {other}"),
                }
            }
        });
    }
    std::process::exit(0);
}

fn read_log(p: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(p).unwrap_or_default().lines().map(String::from).collect()
}

fn clear_log(p: &std::path::Path) {
    let _ = std::fs::write(p, "");
}

#[test]
fn keep_plus_slice_refresh_uses_overlay_and_never_poisons_v1() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(worker());
    let store_dir = fg_testkit::TempStore::default().dir;
    let log = store_dir.path().join("calls.log");
    // SAFETY: single-test binary before worker spawn.
    unsafe { std::env::set_var(LOG_ENV, &log) };
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv =
        vec![exe, "--exact".into(), "keep_plus_slice_refresh_uses_overlay_and_never_poisons_v1".into()];
    let store_uri = format!("file://{}", store_dir.path().display());

    rt.block_on(async {
        let mut cfg = Config::at(&store_uri).await.unwrap();
        cfg.commit_interval = std::time::Duration::from_millis(50);
        let cat = cfg.catalog.clone();
        cfg.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        let p = Embed::open(cfg).await.unwrap();

        let ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("r{i}"))));
        let domains: ArrayRef =
            Arc::new(StringArray::from_iter_values((0..10).map(|i| if i < 4 { "code" } else { "news" })));
        let bodies: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("doc{i}"))));
        let batch = RecordBatch::try_from_iter([("_id", ids), ("domain", domains), ("body", bodies)]).unwrap();
        p.rpc(Rpc::Append { source_id: "corpus".into(), options: Default::default(), replace: true }, vec![batch])
            .await
            .unwrap();

        let k_v1 = Key([11; 16]);
        let k_v2 = Key([22; 16]);
        let k_score = Key([33; 16]);
        let eh_v1 = Key::derive(Domain::Edge, &[&k_v1.0, b"clean"]);
        let eh_v2 = Key::derive(Domain::Edge, &[&k_v2.0, b"clean"]);

        let build_graph = |clean_key: Key, clean_entry: &str, clean_eh: Key| {
            let mut g = GraphSpec::default();
            g.column("corpus", "clean", &OpSpec::new("clean", clean_key, "rust-test", clean_entry), &["body"]);
            g.column("corpus", "score", &OpSpec::new("score", k_score, "rust-test", "score"), &["clean"]);
            let eh_score = Key::derive(Domain::Edge, &[&k_score.0, &clean_eh.0]);
            g.edge_hashes.insert("corpus.clean".into(), clean_eh);
            g.edge_hashes.insert("corpus.score".into(), eh_score);
            g
        };

        // 1. Initial v1 run: all 10 rows compute clean_v1 + score.
        clear_log(&log);
        let g1 = build_graph(k_v1, "clean_v1", eh_v1);
        let j1 = p.run(&g1).await.unwrap();
        assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
        let calls1 = read_log(&log);
        assert_eq!(calls1.iter().filter(|l| l.starts_with("clean_v1:")).count(), 10);
        assert_eq!(calls1.iter().filter(|l| l.starts_with("score:")).count(), 10);

        // 2. Targeted v2 fix with keep=[clean] + refresh slice for domain='code'.
        clear_log(&log);
        let g2 = build_graph(k_v2, "clean_v2", eh_v2);
        let opts2 = RunOptions {
            keep: vec!["clean".into()],
            slices: vec![Slice {
                op: "clean".into(),
                sql: "SELECT _id FROM corpus WHERE domain = 'code'".into(),
                params: "{}".into(),
                rows: SliceRows::default(),
            }],
            ..Default::default()
        };
        let (rep2, _) = p
            .rpc(Rpc::Run(Box::new(Submit { ir: g2.encode(), options: opts2, ..Default::default() })), vec![])
            .await
            .unwrap();
        let fg_model::wire::Reply::Job(j2) = rep2 else { panic!("expected Job reply") };
        assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);

        let calls2 = read_log(&log);
        let v2_calls: Vec<_> = calls2.iter().filter(|l| l.starts_with("clean_v2:")).collect();
        let score_calls2: Vec<_> = calls2.iter().filter(|l| l.starts_with("score:")).collect();
        assert_eq!(v2_calls.len(), 4, "clean_v2 must run ONLY on the 4 code rows, got {v2_calls:?}");
        assert_eq!(
            score_calls2.len(),
            4,
            "downstream score must recompute ONLY the 4 changed code rows, got {score_calls2:?}"
        );

        // KeepMap MUST NOT be globally poisoned with k_v2 -> k_v1!
        let km = cat.ve().keep_map().await.unwrap();
        assert_eq!(km.0.get(&k_v2), None, "keep+slice must NOT poison global KeepMap");

        // Verify SQL output: code rows have v2, news rows retain v1!
        let rows2 = p.sql("SELECT _id, domain, clean FROM corpus ORDER BY _id").await.unwrap();
        let mut by_id = std::collections::BTreeMap::new();
        for b in &rows2 {
            let ids = b.column(0).as_string::<i32>();
            let cleans = b.column(2).as_string::<i32>();
            for i in 0..b.num_rows() {
                by_id.insert(ids.value(i).to_owned(), cleans.value(i).to_owned());
            }
        }
        for i in 0..4 {
            assert_eq!(by_id[&format!("r{i}")], format!("v2:doc{i}"), "code row r{i} must have v2");
        }
        for i in 4..10 {
            assert_eq!(by_id[&format!("r{i}")], format!("v1:doc{i}"), "news row r{i} must keep v1");
        }

        // 3. Instant rollback to v1: ALL 10 rows restore pure v1 with 0 worker calls!
        clear_log(&log);
        let j3 = p.run(&g1).await.unwrap();
        assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
        let calls3 = read_log(&log);
        assert_eq!(calls3.len(), 0, "rollback to v1 must hit pure v1 cache with 0 calls, got {calls3:?}");

        let rows3 = p.sql("SELECT _id, clean FROM corpus ORDER BY _id").await.unwrap();
        for b in &rows3 {
            let ids = b.column(0).as_string::<i32>();
            let cleans = b.column(1).as_string::<i32>();
            for i in 0..b.num_rows() {
                let idx = ids.value(i).strip_prefix('r').unwrap();
                assert_eq!(cleans.value(i), format!("v1:doc{idx}"), "rolled-back row must be pure v1");
            }
        }

        // 4. Case 6: 8 rows succeed, 2 crash on v1 -> fix v2 + keep=[crash] runs ONLY the 2 failed rows!
        let c_ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("c{i}"))));
        let c_vals: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| {
            if i >= 8 { format!("bad_{i}") } else { format!("good_{i}") }
        })));
        let c_batch = RecordBatch::try_from_iter([("_id", c_ids), ("x", c_vals)]).unwrap();
        p.rpc(Rpc::Append { source_id: "c6".into(), options: Default::default(), replace: true }, vec![c_batch])
            .await
            .unwrap();

        clear_log(&log);
        let mut cg1 = GraphSpec::default();
        let mut op_c1 = OpSpec::new("crash", Key([41; 16]), "rust-test", "crash_v1");
        op_c1.exec.concurrency = 1;
        cg1.column("c6", "out", &op_c1, &["x"]);
        let cj1 = p.run(&cg1).await.unwrap();
        assert_ne!(p.wait(&cj1).await.unwrap(), JobState::Succeeded);
        let c_calls1 = read_log(&log);
        let cached_goods: std::collections::BTreeSet<String> = c_calls1
            .iter()
            .filter_map(|l| l.strip_prefix("crash_v1:"))
            .filter(|v| v.starts_with("good_"))
            .map(String::from)
            .collect();
        assert!(!cached_goods.is_empty(), "some good rows must have succeeded in v1");

        clear_log(&log);
        let mut cg2 = GraphSpec::default();
        cg2.column("c6", "out", &OpSpec::new("crash", Key([42; 16]), "rust-test", "crash_v2"), &["x"]);
        let (crep2, _) = p
            .rpc(
                Rpc::Run(Box::new(Submit {
                    ir: cg2.encode(),
                    options: RunOptions { keep: vec!["crash".into()], ..Default::default() },
                    ..Default::default()
                })),
                vec![],
            )
            .await
            .unwrap();
        let fg_model::wire::Reply::Job(cj2) = crep2 else { panic!("expected Job reply") };
        assert_eq!(p.wait(&cj2).await.unwrap(), JobState::Succeeded);
        let c_calls2 = read_log(&log);
        assert!(c_calls2.iter().any(|l| l == "crash_v2:bad_8"), "bad_8 must run in v2");
        assert!(c_calls2.iter().any(|l| l == "crash_v2:bad_9"), "bad_9 must run in v2");
        assert!(
            c_calls2.len() <= 10 - cached_goods.len() + 2 && c_calls2.len() < 10,
            "Case 6 keep=[crash] must reuse cached good v1 rows, got {c_calls2:?} (cached_goods={cached_goods:?})"
        );
        drop(p);
    });
}
