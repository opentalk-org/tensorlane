//! Phase 1 integration test: failed runs write `refs/failed/<job>` without advancing
//! `refs/heads/main`, preserve cached upstream outputs across Stage 1 -> Stage 2 recovery,
//! and advance `refs/heads/main` once Stage 2 succeeds.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{
    ids::Key,
    record::JobState,
    wire::{Mark, Msg, Rpc},
};
use fg_store::{commit::StoreCatalog, objstore::Store};
use std::{path::PathBuf, sync::Arc};

const MARKER_ENV: &str = "FG_TEST_REFS_TRAIN_COUNT";

async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let marker = std::env::var(MARKER_ENV).map(PathBuf::from).ok();
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        let marker = marker.clone();
        tokio::spawn(async move {
            while let Ok(Some(Msg::Call(call))) = s.recv().await {
                match call.entry.as_str() {
                    "train" => {
                        if let Some(p) = &marker {
                            let n: usize =
                                std::fs::read_to_string(p).ok().and_then(|s| s.parse().ok()).unwrap_or(0);
                            std::fs::write(p, (n + 1).to_string()).unwrap();
                        }
                        let y = RecordBatch::try_from_iter([("ckpt", call.args.column(0).clone())]).unwrap();
                        s.send(Msg::Batch(y)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    "eval_bad" => {
                        s.send(Msg::Error {
                            type_name: "RuntimeError".into(),
                            message: "bad compile prefix".into(),
                            traceback: "eval_bad:1".into(),
                        })
                        .await
                        .unwrap();
                    }
                    "eval_good" => {
                        let y = RecordBatch::try_from_iter([("score", call.args.column(0).clone())]).unwrap();
                        s.send(Msg::Batch(y)).await.unwrap();
                        s.send(Msg::Mark(Mark::End)).await.unwrap();
                    }
                    other => panic!("unexpected target {other}"),
                }
            }
        });
    }
    std::process::exit(0);
}

#[test]
fn failed_run_sets_failed_ref_and_stage2_reuses_checkpoint() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(worker());
    let store_dir = fg_testkit::TempStore::default().dir;
    let marker = store_dir.path().join("train_calls.txt");
    // SAFETY: set before spawning worker subprocesses in this single-test binary.
    unsafe { std::env::set_var(MARKER_ENV, &marker) };
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), "failed_run_sets_failed_ref_and_stage2_reuses_checkpoint".into()];
    let store_uri = format!("file://{}", store_dir.path().display());

    rt.block_on(async {
        let mut cfg = Config::at(&store_uri).await.unwrap();
        cfg.commit_interval = std::time::Duration::from_millis(50);
        let cat1 = cfg.catalog.clone();
        cfg.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        let p = Embed::open(cfg).await.unwrap();

        let id: ArrayRef = Arc::new(StringArray::from_iter_values(["r0", "r1", "r2"]));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values([10, 20, 30]));
        let rows = RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
        p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, vec![rows])
            .await
            .unwrap();

        let train_eh = Key::derive(fg_model::ids::Domain::Edge, &[&[1; 16], b"ckpt"]);
        let eval_bad_eh = Key::derive(fg_model::ids::Domain::Edge, &[&[2; 16], &train_eh.0]);
        let eval_good_eh = Key::derive(fg_model::ids::Domain::Edge, &[&[3; 16], &train_eh.0]);
        let ve_table = fg_model::edge::VeTableDef {
            source_id: "t".into(),
            root_ord: Some(0),
            root_cols: vec![("x".into(), 0)],
            derived_edges: std::collections::BTreeMap::new(),
            view_sql: None,
        };

        let mut g1 = GraphSpec::default();
        g1.column("t", "ckpt", &OpSpec::new("train", Key([1; 16]), "rust-test", "train"), &["x"]);
        g1.column("t", "score", &OpSpec::new("eval", Key([2; 16]), "rust-test", "eval_bad"), &["ckpt"]);
        g1.edge_hashes.insert("t.ckpt".into(), train_eh);
        g1.edge_hashes.insert("t.score".into(), eval_bad_eh);
        g1.ve_tables.insert(
            "t".into(),
            fg_model::edge::VeTableDef {
                derived_edges: std::collections::BTreeMap::from([
                    ("ckpt".into(), train_eh),
                    ("score".into(), eval_bad_eh),
                ]),
                ..ve_table.clone()
            },
        );
        let job1 = p.run(&g1).await.unwrap();
        let state1 = p.wait(&job1).await.unwrap();
        assert_ne!(state1, JobState::Succeeded, "stage 1 eval must fail or be partial, got {state1:?}");

        let train_calls_1: usize = std::fs::read_to_string(&marker).unwrap().parse().unwrap();
        assert!(train_calls_1 >= 1, "stage 1 must run train");

        assert_eq!(cat1.ve().resolve_ref("main").await.unwrap(), None, "failed run must not move main");
        assert_eq!(
            cat1.ve().resolve_ref(&format!("refs/failed/{job1}")).await.unwrap().as_deref(),
            Some(job1.to_string().as_str()),
            "failed run must record refs/failed/<job>"
        );
        drop(cat1);

        // Stage 2: fix eval_good, keep train unchanged -> train reused from cache, main advances.
        let mut g2 = GraphSpec::default();
        g2.column("t", "ckpt", &OpSpec::new("train", Key([1; 16]), "rust-test", "train"), &["x"]);
        g2.column("t", "score", &OpSpec::new("eval", Key([3; 16]), "rust-test", "eval_good"), &["ckpt"]);
        g2.edge_hashes.insert("t.ckpt".into(), train_eh);
        g2.edge_hashes.insert("t.score".into(), eval_good_eh);
        g2.ve_tables.insert(
            "t".into(),
            fg_model::edge::VeTableDef {
                derived_edges: std::collections::BTreeMap::from([
                    ("ckpt".into(), train_eh),
                    ("score".into(), eval_good_eh),
                ]),
                ..ve_table
            },
        );
        let job2 = p.run(&g2).await.unwrap();
        let state2 = p.wait(&job2).await.unwrap();
        assert_eq!(state2, JobState::Succeeded, "stage 2 must succeed");
        drop(p);

        let train_calls_2: usize = std::fs::read_to_string(&marker).unwrap().parse().unwrap();
        assert_eq!(train_calls_2, train_calls_1, "stage 2 must reuse cached train checkpoint");

        // Replay _commits/ into a fresh in-memory StoreCatalog to prove WAL durability.
        let store = Store::connect(&store_uri, &[]).unwrap();
        let cat2 = StoreCatalog::open_memory().await.unwrap();
        cat2.takeover_and_replay(&store, "reader2", 200).await.unwrap();
        assert_eq!(
            cat2.resolve_ref("main").await.unwrap().as_deref(),
            Some(job2.to_string().as_str()),
            "succeeded stage 2 must advance refs/heads/main"
        );
        assert_eq!(
            cat2.resolve_ref(&format!("refs/failed/{job1}")).await.unwrap().as_deref(),
            Some(job1.to_string().as_str()),
            "stage 1 failed ref remains durable across replay"
        );
    });
}
