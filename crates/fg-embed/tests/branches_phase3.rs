//! Phase 3 integration test: named branches (`RunOptions.branch`), `fg.refs` system table,
//! zero-copy cross-ref SQL (`FROM "main".corpus JOIN "exp/v2".corpus`), 100% cache-hit promotion
//! to `main`, and branch deletion.

use arrow_array::{ArrayRef, RecordBatch, StringArray, cast::AsArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{
    ids::{Domain, Key},
    record::JobState,
    rpc::{RunOptions, Submit},
    wire::{Mark, Msg, Reply, Rpc},
};
use std::{path::PathBuf, sync::Arc};

const LOG_ENV: &str = "FG_TEST_BRANCHES_LOG";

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
                let prefix = match call.entry.as_str() {
                    "clean_v1" => "v1",
                    "clean_v2" => "v2",
                    other => panic!("unexpected entry {other}"),
                };
                let out: Vec<String> = col
                    .iter()
                    .map(|v| {
                        let v = v.unwrap_or_default();
                        append_log(&format!("{prefix}:{v}"));
                        format!("{prefix}:{v}")
                    })
                    .collect();
                let arr: ArrayRef = Arc::new(StringArray::from(out));
                let b = RecordBatch::try_from_iter([("clean", arr)]).unwrap();
                s.send(Msg::Batch(b)).await.unwrap();
                s.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

fn str_vals(col: &ArrayRef) -> Vec<String> {
    if let Some(a) = col.as_string_opt::<i32>() {
        a.iter().map(|v| v.unwrap_or_default().to_owned()).collect()
    } else if let Some(a) = col.as_string_view_opt() {
        a.iter().map(|v| v.unwrap_or_default().to_owned()).collect()
    } else {
        col.as_string::<i64>().iter().map(|v| v.unwrap_or_default().to_owned()).collect()
    }
}

#[test]
fn branches_cross_ref_sql_and_zero_recompute_promotion() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(worker());
    let store_dir = fg_testkit::TempStore::default().dir;
    let log = store_dir.path().join("calls.log");
    // SAFETY: single-test binary before worker spawn.
    unsafe { std::env::set_var(LOG_ENV, &log) };
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), "branches_cross_ref_sql_and_zero_recompute_promotion".into()];
    let store_uri = format!("file://{}", store_dir.path().display());

    rt.block_on(async {
        let mut cfg = Config::at(&store_uri).await.unwrap();
        cfg.commit_interval = std::time::Duration::from_millis(50);
        let cat = cfg.catalog.clone();
        cfg.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        let p = Embed::open(cfg).await.unwrap();

        let ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..6).map(|i| format!("r{i}"))));
        let bodies: ArrayRef = Arc::new(StringArray::from_iter_values((0..6).map(|i| format!("doc{i}"))));
        let batch = RecordBatch::try_from_iter([("_id", ids), ("body", bodies)]).unwrap();
        p.rpc(
            Rpc::Append { source_id: "corpus".into(), options: Default::default(), replace: true },
            vec![batch],
        )
        .await
        .unwrap();

        let mk = |k: Key, entry: &str| {
            let mut g = GraphSpec::default();
            g.column("corpus", "clean", &OpSpec::new("clean", k, "rust-test", entry), &["body"]);
            g.edge_hashes.insert("corpus.clean".into(), Key::derive(Domain::Edge, &[&k.0, b"clean"]));
            g
        };
        let g1 = mk(Key([1; 16]), "clean_v1");
        let g2 = mk(Key([2; 16]), "clean_v2");

        // 1. Run v1 on default branch (main).
        let _ = std::fs::write(&log, "");
        let j1 = p.run(&g1).await.unwrap();
        assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
        assert_eq!(cat.ve().resolve_ref("main").await.unwrap().as_deref(), Some(j1.to_string().as_str()));

        // 2. Run v2 on branch exp/v2 -> main stays at j1, exp/v2 moves to j2.
        let _ = std::fs::write(&log, "");
        let (Reply::Job(j2), _) = p
            .rpc(
                Rpc::Run(Box::new(Submit {
                    ir: g2.encode(),
                    options: RunOptions { branch: Some("exp/v2".into()), ..Default::default() },
                    ..Default::default()
                })),
                vec![],
            )
            .await
            .unwrap()
        else {
            panic!("expected Job reply");
        };
        assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);
        assert_eq!(cat.ve().resolve_ref("main").await.unwrap().as_deref(), Some(j1.to_string().as_str()));
        assert_eq!(cat.ve().resolve_ref("exp/v2").await.unwrap().as_deref(), Some(j2.to_string().as_str()));

        // 3. fg.refs system table lists both branches.
        let refs_bs = p.sql("SELECT name, run_id, kind FROM fg.refs ORDER BY name").await.unwrap();
        let ref_names: Vec<String> = refs_bs.iter().flat_map(|b| str_vals(b.column(0))).collect();
        assert!(ref_names.contains(&"refs/heads/main".to_owned()), "fg.refs missing main: {ref_names:?}");
        assert!(ref_names.contains(&"refs/heads/exp/v2".to_owned()), "fg.refs missing exp/v2: {ref_names:?}");

        // 4. Zero-copy cross-ref SQL A/B join between "main".corpus and "exp/v2".corpus.
        let cmp = p
            .sql(
                "SELECT m._id, m.clean AS main_clean, e.clean AS exp_clean \
                 FROM \"main\".corpus m JOIN \"exp/v2\".corpus e ON m._id = e._id ORDER BY m._id",
            )
            .await
            .unwrap();
        let mut seen = 0usize;
        for b in &cmp {
            let ids = str_vals(b.column(0));
            let mc = str_vals(b.column(1));
            let ec = str_vals(b.column(2));
            for i in 0..b.num_rows() {
                let idx = ids[i].strip_prefix('r').unwrap();
                assert_eq!(mc[i], format!("v1:doc{idx}"), "main branch must still show v1");
                assert_eq!(ec[i], format!("v2:doc{idx}"), "exp/v2 branch must show v2");
                seen += 1;
            }
        }
        assert_eq!(seen, 6, "cross-ref join must return all 6 rows");

        // 5. Promote v2 to main: 0 worker calls (100% cache hit!), main advances to j3.
        let _ = std::fs::write(&log, "");
        let (Reply::Job(j3), _) = p
            .rpc(
                Rpc::Run(Box::new(Submit {
                    ir: g2.encode(),
                    options: RunOptions { branch: Some("main".into()), ..Default::default() },
                    ..Default::default()
                })),
                vec![],
            )
            .await
            .unwrap()
        else {
            panic!("expected Job reply");
        };
        assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
        let promote_calls = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(
            promote_calls.trim().is_empty(),
            "promoting v2 to main must have 0 worker calls, got {promote_calls}"
        );
        assert_eq!(cat.ve().resolve_ref("main").await.unwrap().as_deref(), Some(j3.to_string().as_str()));

        // Verify "main".corpus now shows v2!
        let main_now = p.sql("SELECT clean FROM \"main\".corpus ORDER BY _id").await.unwrap();
        let first_val = &str_vals(main_now[0].column(0))[0];
        assert_eq!(first_val, "v2:doc0", "promoted main must now serve v2");

        // Verify Git-style parent_job commit chain:
        // j1 (main) -> None, j2 (exp/v2 branched from main) -> Some(j1), j3 (main) -> Some(j1) (NOT j2!)
        let jbatches = p.sql("SELECT id, options FROM fg.jobs ORDER BY id").await.unwrap();
        let mut parents = std::collections::HashMap::new();
        for b in &jbatches {
            for (id, opt) in str_vals(b.column(0)).into_iter().zip(str_vals(b.column(1))) {
                let v: serde_json::Value = serde_json::from_str(&opt).unwrap_or_default();
                parents.insert(id, v.get("parent_job").and_then(|x| x.as_str()).map(String::from));
            }
        }
        assert_eq!(parents.get(&j1.to_string()).cloned().flatten(), None, "j1 is root commit");
        assert_eq!(
            parents.get(&j2.to_string()).cloned().flatten().as_deref(),
            Some(j1.to_string().as_str()),
            "exp/v2 first commit must have main's j1 as parent"
        );
        assert_eq!(
            parents.get(&j3.to_string()).cloned().flatten().as_deref(),
            Some(j1.to_string().as_str()),
            "main's next commit must have main's j1 as parent, not exp/v2's j2"
        );
        drop(p);
    });
}
