//! Views over columns their own job computes: a view row waits for the cells it reads.

use arrow_array::builder::{ListBuilder, NullBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use std::sync::Arc;

/// Serves `inc` (`x + 1` per row, at once) when re-executed as a worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(stream) = link.accept().await {
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = stream.recv().await {
                let x = call.args.column(0).as_primitive::<Int64Type>();
                let y: ArrayRef = Arc::new(x.iter().map(|x| x.map(|x| x + 1)).collect::<Int64Array>());
                // `late` has no value below 1000: those calls reply untyped (all NULL).
                let late = call.entry == "late" && x.iter().all(|x| x.is_some_and(|x| x < 1000));
                let y = if late { Arc::new(arrow_array::NullArray::new(x.len())) } else { y };
                // `list` gives `[x + 1]` from 1000 on and `[]` below: those calls reply `List(Null)`.
                let y = match (call.entry == "list", x.iter().all(|x| x.is_some_and(|x| x < 1000))) {
                    (true, true) => {
                        let mut empty = ListBuilder::new(NullBuilder::new());
                        x.iter().for_each(|_| empty.append(true));
                        Arc::new(empty.finish())
                    }
                    (true, false) => Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                        x.iter().map(|x| x.map(|x| if x < 1000 { vec![] } else { vec![Some(x + 1)] })),
                    )),
                    _ => y,
                };
                // `wide` gives ints below 1000 and, in a call that reaches 1000, floats (`x + 0.5` from 1000).
                let y: ArrayRef = match call.entry == "wide" && x.iter().any(|x| x.is_some_and(|x| x >= 1000))
                {
                    true => Arc::new(Float64Array::from_iter(
                        x.iter().map(|x| x.map(|x| if x < 1000 { (x + 1) as f64 } else { x as f64 + 0.5 })),
                    )),
                    false => y,
                };
                stream.send(Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap())).await.unwrap();
                stream.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

/// One in-process node whose `rust-test` workers re-execute `test`.
async fn open(test: &str) -> (TempStore, Embed) {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into(), "--nocapture".into()];
    config.launchers = vec![Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = std::time::Duration::from_millis(50);
    (s, Embed::open(config).await.unwrap())
}

/// The values of the first column of `q`, a text column; NULL is `-`.
async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let batches = p.sql(q).await.unwrap();
    let col = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").into()).collect()
    };
    batches.iter().flat_map(col).collect()
}

#[tokio::test]
async fn a_view_reads_the_cells_its_job_computes() {
    view_of("a_view_reads_the_cells_its_job_computes", "inc").await;
}

#[tokio::test]
async fn a_view_types_a_column_by_its_first_value() {
    view_of("a_view_types_a_column_by_its_first_value", "late").await;
}

#[tokio::test]
async fn a_view_types_a_list_column_by_its_first_item() {
    view_of("a_view_types_a_list_column_by_its_first_item", "list").await;
}

#[tokio::test]
async fn a_view_widens_a_column_that_later_holds_floats() {
    view_of("a_view_widens_a_column_that_later_holds_floats", "wide").await;
}

/// `o`: a view of a column `op` computes in the same job; below 1000, `late` gives NULL and
/// `list` an empty list.
async fn view_of(test: &str, op: &str) {
    let (_s, p) = open(test).await;
    let n = 2000;
    let rows = |r: std::ops::Range<i64>| {
        let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("r{i}"))));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r));
        RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
    };
    // Two fragments, so the view's first committed batch holds only rows below 1000.
    p.define("t", rows(0..n / 2)).await.unwrap();
    p.rpc(
        fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![rows(n / 2..n)],
    )
    .await
    .unwrap();
    // A fresh column and the view reading it run in one job: the view's committed read has no
    // `o_w` yet, so each row waits for its cell on the live edge.
    let mut g = GraphSpec::default();
    g.column("t", "o_w", &OpSpec::new(op, Key([5; 16]), "rust-test", op), &["x"]);
    g.view("o", "SELECT _id, o_w AS v FROM t");
    let job = p.run(&g).await.unwrap();
    let Ok(state) = tokio::time::timeout(std::time::Duration::from_secs(20), p.wait(&job)).await else {
        let calls = texts(&p, "SELECT CAST(sum(rows_out) AS VARCHAR) FROM fg.calls").await;
        let errors = texts(&p, "SELECT message FROM fg.errors").await;
        panic!("the job runs after 20 s; {calls:?} rows out of calls, errors {errors:?}");
    };
    assert_eq!(state.unwrap(), JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
    let q = match op {
        "wide" => "SELECT CAST(CAST(v * 2 AS BIGINT) AS VARCHAR) FROM o ORDER BY _pos",
        _ => "SELECT CAST(v AS VARCHAR) FROM o ORDER BY _pos",
    };
    let got = texts(&p, q).await;
    let want = (0..n).map(|x| match (op, x < 1000) {
        ("late", true) => "-".into(),
        ("list", true) => "[]".into(),
        ("list", false) => format!("[{}]", x + 1),
        ("wide", true) => (2 * (x + 1)).to_string(),
        ("wide", false) => (2 * x + 1).to_string(),
        _ => (x + 1).to_string(),
    });
    assert_eq!(got, want.collect::<Vec<_>>(), "every row's cell, in order");
}

#[tokio::test]
async fn a_view_reads_the_cell_an_update_recomputes() {
    let (_s, p) = open("a_view_reads_the_cell_an_update_recomputes").await;
    let rows = |r: std::ops::Range<i64>, x: i64| {
        let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("r{i}"))));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r.map(|i| i + x)));
        RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
    };
    p.define("t", rows(0..4, 0)).await.unwrap();
    let mut g = GraphSpec::default();
    g.column("t", "o_w", &OpSpec::new("inc", Key([5; 16]), "rust-test", "inc"), &["x"]);
    g.view("o", "SELECT _id, o_w AS v FROM t");
    for _ in 0..2 {
        let job = p.run(&g).await.unwrap();
        let state = p.wait(&job).await.unwrap();
        assert_eq!(state, JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
        // r1's x becomes 11: its cell is dropped, and the next run's view waits for the new one.
        p.rpc(fg_model::rpc::Rpc::Update { source_id: "t".into(), id: "r1".into() }, vec![rows(1..2, 10)])
            .await
            .unwrap();
    }
    let got = texts(&p, "SELECT CAST(v AS VARCHAR) FROM o ORDER BY _pos").await;
    assert_eq!(got, ["1", "12", "3", "4"]);
}

fn int_rows(prefix: &str, r: std::ops::Range<i64>) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("{prefix}{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

async fn active_frags(s: &TempStore, table: &str) -> Vec<fg_model::record::File> {
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let tid = cat.table_id(table).await.unwrap().unwrap();
    let head = cat.head(tid).await.unwrap().unwrap();
    cat.files(tid, head)
        .await
        .unwrap()
        .into_iter()
        .filter(|f| f.id == f.fragment && f.retired.is_none())
        .collect()
}

#[tokio::test]
async fn writer_virtual_zero_copy_and_settlement_on_rerun() {
    let (s, p) = open("writer_virtual_zero_copy_and_settlement_on_rerun").await;
    p.define("s1", int_rows("a", 0..3)).await.unwrap();
    p.define("s2", int_rows("b", 10..13)).await.unwrap();
    let src_groups: std::collections::BTreeSet<_> = active_frags(&s, "s1")
        .await
        .into_iter()
        .chain(active_frags(&s, "s2").await)
        .filter_map(|f| f.group_hash())
        .collect();

    let mut g = GraphSpec::default();
    g.write("combined", "s1");
    g.write("combined", "s2");
    g.column("combined", "y", &OpSpec::new("inc", Key([7; 16]), "rust-test", "inc"), &["x"]);

    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);

    let c_frags = active_frags(&s, "combined").await;
    assert_eq!(c_frags.len(), 2);
    for f in &c_frags {
        assert_eq!(f.size, 0, "virtual Writer fragment must write 0 bytes");
        let sr = f.source_ref().expect("virtual Writer must record SourceRef");
        assert!(sr.virtual_copy, "expected virtual_copy=true");
        assert!(src_groups.contains(&sr.source_group), "must reference existing source group_hash");
    }

    let got =
        texts(&p, "SELECT _id || ':' || _source || ':' || CAST(y AS VARCHAR) FROM combined ORDER BY _pos")
            .await;
    assert_eq!(
        got,
        ["s1/a0:s1:1", "s1/a1:s1:2", "s1/a2:s1:3", "s2/b10:s2:11", "s2/b11:s2:12", "s2/b12:s2:13"]
    );

    let calls_after_j1: i64 =
        texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM fg.calls").await[0].parse().unwrap();
    assert!(calls_after_j1 > 0);

    // Run #2 with zero changes must settle with 0 new calls and 0 new versions on `combined`.
    let v_before =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    let j2 = p.run(&g).await.unwrap();
    assert_eq!(
        p.wait(&j2).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );
    let v_after =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    let calls_after_j2: i64 =
        texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM fg.calls").await[0].parse().unwrap();
    assert_eq!(calls_after_j2, calls_after_j1, "settled rerun must make 0 new op calls");
    assert_eq!(v_after, v_before, "unchanged Writer table must settle without advancing version");
}

#[tokio::test]
async fn writer_incremental_add_source_preserves_existing_fragments() {
    let (s, p) = open("writer_incremental_add_source_preserves_existing_fragments").await;
    p.define("s1", int_rows("a", 0..3)).await.unwrap();
    p.define("s2", int_rows("b", 10..13)).await.unwrap();
    p.define("s3", int_rows("c", 20..22)).await.unwrap();

    let mut g = GraphSpec::default();
    g.write("combined", "s1");
    g.write("combined", "s2");
    g.column("combined", "y", &OpSpec::new("inc", Key([8; 16]), "rust-test", "inc"), &["x"]);
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    let fids_j1: std::collections::BTreeSet<_> =
        active_frags(&s, "combined").await.into_iter().map(|f| f.id).collect();
    assert_eq!(fids_j1.len(), 2);

    // Add s3 to the union: s1 & s2 fragment FileIds must be preserved (not voided/re-copied).
    let mut g2 = GraphSpec::default();
    g2.write("combined", "s1");
    g2.write("combined", "s2");
    g2.write("combined", "s3");
    g2.column("combined", "y", &OpSpec::new("inc", Key([8; 16]), "rust-test", "inc"), &["x"]);
    let j2 = p.run(&g2).await.unwrap();
    assert_eq!(
        p.wait(&j2).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );
    let frags_j2 = active_frags(&s, "combined").await;
    assert_eq!(frags_j2.len(), 3);
    for f in &frags_j2 {
        assert_eq!(f.size, 0, "all fragments of combined must be zero-copy virtual");
    }
    let fids_j2: std::collections::BTreeSet<_> = frags_j2.into_iter().map(|f| f.id).collect();
    assert!(
        fids_j1.is_subset(&fids_j2),
        "existing s1/s2 fragment FileIds {fids_j1:?} must stay active in {fids_j2:?}"
    );

    let got = texts(&p, "SELECT _id || ':' || CAST(y AS VARCHAR) FROM combined ORDER BY _pos").await;
    assert_eq!(
        got,
        ["s1/a0:1", "s1/a1:2", "s1/a2:3", "s2/b10:11", "s2/b11:12", "s2/b12:13", "s3/c20:21", "s3/c21:22"]
    );
    let j2_rows: i64 = texts(
        &p,
        &format!("SELECT CAST(coalesce(sum(rows_out), 0) AS VARCHAR) FROM fg.calls WHERE job = '{j2}'"),
    )
    .await[0]
        .parse()
        .unwrap();
    assert_eq!(j2_rows, 2, "adding s3 should only compute inc for s3's 2 rows");
}

#[tokio::test]
async fn writer_nested_virtual_from_preserves_zero_copy() {
    let (s, p) = open("writer_nested_virtual_from_preserves_zero_copy").await;
    p.define("s1", int_rows("a", 0..3)).await.unwrap();
    let s1_group = active_frags(&s, "s1").await[0].group_hash().unwrap();

    let mut g = GraphSpec::default();
    g.write("mid", "s1");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);

    let mut g2 = GraphSpec::default();
    g2.write("mid", "s1");
    g2.write("top", "mid");
    let j2 = p.run(&g2).await.unwrap();
    assert_eq!(
        p.wait(&j2).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );

    let top_frags = active_frags(&s, "top").await;
    assert_eq!(top_frags.len(), 1);
    assert_eq!(top_frags[0].size, 0, "nested virtual Writer must write 0 bytes");
    let sr = top_frags[0].source_ref().expect("top must have SourceRef");
    assert!(sr.virtual_copy && sr.source_group == s1_group && sr.steps.len() == 2);

    let got = texts(
        &p,
        "SELECT _id || '|' || _parent || '|' || _source || '|' || CAST(x AS VARCHAR) FROM top ORDER BY _pos",
    )
    .await;
    assert_eq!(got, ["mid/s1/a0|s1/a0|mid|0", "mid/s1/a1|s1/a1|mid|1", "mid/s1/a2|s1/a2|mid|2"]);
}

#[tokio::test]
async fn writer_source_delete_and_append_then_settle() {
    let (_s, p) = open("writer_source_delete_and_append_then_settle").await;
    p.define("s1", int_rows("a", 0..3)).await.unwrap();
    let mut g = GraphSpec::default();
    g.write("combined", "s1");
    g.column("combined", "y", &OpSpec::new("inc", Key([9; 16]), "rust-test", "inc"), &["x"]);

    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(y AS VARCHAR) FROM combined ORDER BY _pos").await,
        ["s1/a0:1", "s1/a1:2", "s1/a2:3"]
    );

    p.rpc(
        fg_model::rpc::Rpc::Append { source_id: "s1".into(), options: Default::default(), replace: false },
        vec![int_rows("a", 3..5)],
    )
    .await
    .unwrap();
    let j2 = p.run(&g).await.unwrap();
    assert_eq!(
        p.wait(&j2).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(y AS VARCHAR) FROM combined ORDER BY _pos").await,
        ["s1/a0:1", "s1/a1:2", "s1/a2:3", "s1/a3:4", "s1/a4:5"]
    );
    let v_before =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    let j3 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
    let v_after =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    assert_eq!(v_after, v_before, "rerun after append must settle without advancing version");

    p.rpc(fg_model::rpc::Rpc::Delete { source_id: "s1".into(), ids: vec!["a1".into()] }, vec![])
        .await
        .unwrap();
    let j4 = p.run(&g).await.unwrap();
    assert_eq!(
        p.wait(&j4).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(y AS VARCHAR) FROM combined ORDER BY _pos").await,
        ["s1/a0:1", "s1/a2:3", "s1/a3:4", "s1/a4:5"]
    );
}

#[tokio::test]
async fn writer_removed_source_cleans_up_rows() {
    let (_s, p) = open("writer_removed_source_cleans_up_rows").await;
    p.define("s1", int_rows("a", 0..2)).await.unwrap();
    p.define("s2", int_rows("b", 10..12)).await.unwrap();

    let mut g1 = GraphSpec::default();
    g1.write("combined", "s1");
    g1.write("combined", "s2");
    let j1 = p.run(&g1).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id FROM combined ORDER BY _pos").await,
        ["s1/a0", "s1/a1", "s2/b10", "s2/b11"]
    );

    let mut g2 = GraphSpec::default();
    g2.write("combined", "s1");
    let j2 = p.run(&g2).await.unwrap();
    assert_eq!(
        p.wait(&j2).await.unwrap(),
        JobState::Succeeded,
        "{:?}",
        texts(&p, "SELECT message FROM fg.errors").await
    );
    assert_eq!(texts(&p, "SELECT _id FROM combined ORDER BY _pos").await, ["s1/a0", "s1/a1"]);

    let v_before =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    let j3 = p.run(&g2).await.unwrap();
    assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
    let v_after =
        texts(&p, "SELECT CAST(max(version) AS VARCHAR) FROM fg.versions WHERE table_name = 'combined'")
            .await;
    assert_eq!(v_after, v_before, "rerun after removing source must settle");
}

#[tokio::test]
async fn simple_view_streams_multi_chunk_union_without_collecting_all() {
    let (s, p) = open("simple_view_streams_multi_chunk_union_without_collecting_all").await;
    // 140k rows across 2 tables exceeds VIEW_CHUNK_ROWS (131_072) so SimpleViewDriver must flush >1 chunk.
    p.define("a", int_rows("a", 0..70_000)).await.unwrap();
    p.define("b", int_rows("b", 70_000..140_000)).await.unwrap();
    let mut g = GraphSpec::default();
    g.view("u", "SELECT _id, x FROM a UNION ALL SELECT _id, x FROM b");
    let j = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j).await.unwrap(), JobState::Succeeded);
    assert!(
        active_frags(&s, "u").await.len() > 1,
        "140k-row streaming view must flush multiple bounded fragments"
    );
    let cnt = texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM u").await;
    let sum = texts(&p, "SELECT CAST(sum(x) AS VARCHAR) FROM u").await;
    assert_eq!(cnt, ["140000"]);
    assert_eq!(sum, [((140_000i64 * 139_999) / 2).to_string()]);
}

#[tokio::test]
async fn sql_tier1_where_filter_is_zero_copy_virtual_and_chains_with_writer() {
    let (s, p) = open("sql_tier1_where_filter_is_zero_copy_virtual_and_chains_with_writer").await;
    p.define("rec", int_rows("r", 0..20)).await.unwrap();
    let rec_group = active_frags(&s, "rec").await[0].group_hash().unwrap();

    let mut g = GraphSpec::default();
    g.view("pl_audio", "SELECT _id, x FROM rec WHERE x >= 10");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);

    let pl_frags = active_frags(&s, "pl_audio").await;
    assert_eq!(pl_frags.len(), 1);
    assert_eq!(pl_frags[0].size, 0, "Tier-1 WHERE filter view (>=5% selectivity) must be zero-copy");
    let sr = pl_frags[0].source_ref().expect("pl_audio must have SourceRef");
    assert!(sr.virtual_copy && sr.source_group == rec_group);
    assert_eq!(sr.keep_offsets, Some((10u32..20u32).collect()));

    let mut g2 = GraphSpec::default();
    g2.view("pl_audio", "SELECT _id, x FROM rec WHERE x >= 10");
    g2.write("alice", "pl_audio");
    g2.column("alice", "y", &OpSpec::new("inc", Key([0x41; 16]), "rust-test", "inc"), &["x"]);
    let j2 = p.run(&g2).await.unwrap();
    assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);

    let a_frags = active_frags(&s, "alice").await;
    assert_eq!(a_frags.len(), 1);
    assert_eq!(a_frags[0].size, 0, "Writer chaining over zero-copy WHERE view must stay zero-copy");
    let got = texts(&p, "SELECT _id || ':' || CAST(y AS VARCHAR) FROM alice ORDER BY _pos").await;
    let want: Vec<String> = (10..20).map(|i| format!("pl_audio/r{i}:{}", i + 1)).collect();
    assert_eq!(got, want);
}

#[tokio::test]
async fn sql_tier1_union_all_is_zero_copy_virtual() {
    let (s, p) = open("sql_tier1_union_all_is_zero_copy_virtual").await;
    p.define("a", int_rows("a", 0..3)).await.unwrap();
    p.define("b", int_rows("b", 10..13)).await.unwrap();
    let mut g = GraphSpec::default();
    g.view("u", "SELECT _id, x FROM a UNION ALL SELECT _id, x FROM b");
    let j = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j).await.unwrap(), JobState::Succeeded);

    let frags = active_frags(&s, "u").await;
    assert_eq!(frags.len(), 2);
    for f in &frags {
        assert_eq!(f.size, 0, "Tier-1 UNION ALL view must be zero-copy virtual");
        assert!(f.source_ref().is_some_and(|sr| sr.virtual_copy));
    }
    let got = texts(&p, "SELECT _id || ':' || CAST(x AS VARCHAR) FROM u ORDER BY _pos").await;
    assert_eq!(got, ["a0:0", "a1:1", "a2:2", "b10:10", "b11:11", "b12:12"]);
}

#[tokio::test]
async fn sql_tier1_edge_cases_deletes_empty_virtual_and_widening() {
    let (_s, p) = open("sql_tier1_edge_cases_deletes_empty_virtual_and_widening").await;
    p.define("src", int_rows("r", 0..5)).await.unwrap();
    // 1. Delete r1, then run WHERE filter over deleted fragment (must not OOB or shift rows).
    p.rpc(fg_model::rpc::Rpc::Delete { source_id: "src".into(), ids: vec!["r1".into()] }, vec![])
        .await
        .unwrap();
    let mut g = GraphSpec::default();
    g.view("filtered", "SELECT _id, x FROM src WHERE x >= 2");
    g.view("empty_v", "SELECT _id, x FROM src WHERE x > 999");
    g.write("mid", "src");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(x AS VARCHAR) FROM filtered ORDER BY _pos").await,
        ["r2:2", "r3:3", "r4:4"]
    );
    assert_eq!(texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM empty_v").await, ["0"]);

    // 2. WHERE over a virtual Writer table + mismatched-type UNION ALL (Int64 vs Float64).
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["f0", "f1"]));
    let fs: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5]));
    p.define("flts", RecordBatch::try_from_iter([("_id", ids), ("x", fs)]).unwrap()).await.unwrap();
    let mut g2 = GraphSpec::default();
    g2.view("mid_f", "SELECT _id, x FROM mid WHERE x >= 3");
    g2.view("mixed_u", "SELECT _id, x FROM src UNION ALL SELECT _id, x FROM flts");
    let j2 = p.run(&g2).await.unwrap();
    assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(x AS VARCHAR) FROM mid_f ORDER BY _pos").await,
        ["src/r3:3", "src/r4:4"]
    );
    assert_eq!(texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM mixed_u").await, ["6"]);
}

#[tokio::test]
async fn inc_view_join_handles_right_side_update_and_delete() {
    let (_s, p) = open("inc_view_join_handles_right_side_update_and_delete").await;
    p.define("l", int_rows("k", 0..3)).await.unwrap();
    p.define("r", int_rows("k", 0..3)).await.unwrap();

    let mut g = GraphSpec::default();
    g.view("jv", "SELECT l._id, l.x + r.x AS z FROM l JOIN r ON l._id = r._id");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(z AS VARCHAR) FROM jv ORDER BY _id").await,
        ["k0:0", "k1:2", "k2:4"]
    );

    // Update ONLY right side (k1: 1 -> 100) while left side has zero delta!
    let r_upd = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["k1"])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![100])) as ArrayRef),
    ])
    .unwrap();
    p.rpc(fg_model::rpc::Rpc::Update { source_id: "r".into(), id: "k1".into() }, vec![r_upd]).await.unwrap();
    let j2 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(z AS VARCHAR) FROM jv ORDER BY _id").await,
        ["k0:0", "k1:101", "k2:4"],
        "IncViewDriver Mode::Join must pick up right-side updates"
    );

    // Delete ONLY right side (k0) while left side has zero delta!
    p.rpc(fg_model::rpc::Rpc::Delete { source_id: "r".into(), ids: vec!["k0".into()] }, vec![])
        .await
        .unwrap();
    let j3 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(z AS VARCHAR) FROM jv ORDER BY _id").await,
        ["k1:101", "k2:4"],
        "IncViewDriver Mode::Join must propagate right-side deletes"
    );
}

#[tokio::test]
async fn inc_view_join_probes_unindexed_virtual_right_table() {
    let (_s, p) = open("inc_view_join_probes_unindexed_virtual_right_table").await;
    p.define("r_src", int_rows("k", 0..4)).await.unwrap();
    let l_init = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["r_src/k0", "r_src/k1"])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])
    .unwrap();
    p.define("l", l_init).await.unwrap();

    let mut g = GraphSpec::default();
    g.write("r_virt", "r_src");
    g.view("jv", "SELECT l._id, l.x + r_virt.x AS z FROM l JOIN r_virt ON l._id = r_virt._id");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(z AS VARCHAR) FROM jv ORDER BY _id").await,
        ["r_src/k0:10", "r_src/k1:21"]
    );

    // Append to left side: IncViewDriver must probe unindexed virtual r_virt (tail_start == tail_end == 0).
    let l_add = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["r_src/k2"])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![30])) as ArrayRef),
    ])
    .unwrap();
    p.rpc(
        fg_model::rpc::Rpc::Append { source_id: "l".into(), options: Default::default(), replace: false },
        vec![l_add],
    )
    .await
    .unwrap();
    let j2 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(z AS VARCHAR) FROM jv ORDER BY _id").await,
        ["r_src/k0:10", "r_src/k1:21", "r_src/k2:32"],
        "IncViewDriver probe_ids must find matches in unindexed virtual/ext_parquet tables"
    );
}

#[tokio::test]
async fn inc_view_select_star_and_fk_join_right_delete() {
    let (_s, p) = open("inc_view_select_star_and_fk_join_right_delete").await;
    p.define("t", int_rows("a", 0..3)).await.unwrap();
    let mut g = GraphSpec::default();
    g.view("v_star", "SELECT * FROM t WHERE x >= 1");
    let j1 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j1).await.unwrap(), JobState::Succeeded);
    assert_eq!(texts(&p, "SELECT _id FROM v_star ORDER BY _id").await, ["a1", "a2"]);
    p.rpc(
        fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![int_rows("a", 3..4)],
    )
    .await
    .unwrap();
    let j2 = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&j2).await.unwrap(), JobState::Succeeded);
    assert_eq!(texts(&p, "SELECT _id FROM v_star ORDER BY _id").await, ["a1", "a2", "a3"]);

    // Non-_id FK join: right-side delete must void matching left row in view.
    let l_rows = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["l0", "l1"])) as ArrayRef),
        ("rk", Arc::new(StringArray::from(vec!["r0", "r1"])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])
    .unwrap();
    p.define("lj", l_rows).await.unwrap();
    p.define("rj", int_rows("r", 0..2)).await.unwrap();
    let mut gj = GraphSpec::default();
    gj.view("jfk", "SELECT lj._id, lj.v + rj.x AS s FROM lj JOIN rj ON lj.rk = rj._id");
    let j3 = p.run(&gj).await.unwrap();
    assert_eq!(p.wait(&j3).await.unwrap(), JobState::Succeeded);
    assert_eq!(
        texts(&p, "SELECT _id || ':' || CAST(s AS VARCHAR) FROM jfk ORDER BY _id").await,
        ["l0:10", "l1:21"]
    );
    p.rpc(fg_model::rpc::Rpc::Delete { source_id: "rj".into(), ids: vec!["r0".into()] }, vec![])
        .await
        .unwrap();
    let j4 = p.run(&gj).await.unwrap();
    assert_eq!(p.wait(&j4).await.unwrap(), JobState::Succeeded);
    assert_eq!(texts(&p, "SELECT _id || ':' || CAST(s AS VARCHAR) FROM jfk ORDER BY _id").await, ["l1:21"]);
}
