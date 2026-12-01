//! Cell calls over real workers (this test binary, re-executed under the `rust-test` tag): out of
//! memory, and commits while a row is still running.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
use fg_embed::{Config, Embed};
use fg_logic::ir::{BatchSpec, GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_store::{catalog::Catalog, objstore::Store};
use std::{io::Write, process::Command, sync::Arc};
const TEST: &str = "oom_sources_classify_alike";
const SIZES: &str = "FG_TEST_OOM_SIZES";
const GATE: &str = "FG_TEST_GATE";
/// Serves `2x` for one row but 4; a call of more rows, or of row 4, runs out of memory as its entry says.
async fn serve(link: fg_link::Link) {
    while let Some(s) = link.accept().await {
        let Ok(Some(Msg::Call(call))) = s.recv().await else { continue };
        let x = call.args.column(0).as_primitive::<Int64Type>().values().to_vec();
        if call.entry == "gated" {
            tokio::spawn(gated(s, x));
            continue;
        }
        let mut log = std::fs::OpenOptions::new().append(true).open(std::env::var(SIZES).unwrap()).unwrap();
        writeln!(log, "{}", x.iter().map(i64::to_string).collect::<Vec<_>>().join(",")).unwrap();
        let oom = |type_name: &str, message: &str| {
            let (type_name, message, traceback) = (type_name.into(), message.into(), String::new());
            Msg::Error { type_name, message, traceback }
        };
        let reply = match (x[..] != [4] && x.len() == 1, &*call.entry) {
            (true, _) => Msg::Batch(
                RecordBatch::try_from_iter([("y", Arc::new(Int64Array::from(vec![2 * x[0]])) as ArrayRef)])
                    .unwrap(),
            ),
            (_, "memory_error") => oom("MemoryError", ""),
            (_, "cuda") => oom("RuntimeError", "CUDA out of memory. Tried to allocate 2.00 GiB"),
            // As the kernel's or the cgroup's OOM killer does.
            _ => return drop(Command::new("kill").args(["-KILL", &std::process::id().to_string()]).status()),
        };
        let end = matches!(reply, Msg::Batch(_));
        s.send(reply).await.unwrap();
        if end {
            s.send(Msg::Mark(Mark::End)).await.unwrap();
        }
    }
}

/// `2x` per row; a row of 5 or more waits until the gate file exists. As the Python worker does
/// (`Finished`), the rows finished before a waiting one are sent while it waits.
async fn gated(s: fg_link::Stream, x: Vec<i64>) {
    let reply = |x: &[i64]| {
        let y: ArrayRef = Arc::new(Int64Array::from_iter_values(x.iter().map(|x| 2 * x)));
        Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap())
    };
    let (ahead, held) = x.split_at(x.iter().position(|x| *x >= 5).unwrap_or(x.len()));
    if !ahead.is_empty() {
        s.send(reply(ahead)).await.unwrap();
    }
    while !held.is_empty() && !std::path::Path::new(&std::env::var(GATE).unwrap()).exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    if !held.is_empty() {
        s.send(reply(held)).await.unwrap();
    }
    s.send(Msg::Mark(Mark::End)).await.unwrap();
}

async fn open(s: &fg_testkit::TempStore, test: &str) -> Embed {
    let catalog = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(Store::new(Arc::new(s.faults.clone()), &s.url).unwrap(), catalog);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into()];
    config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = std::time::Duration::from_millis(50);
    Embed::open(config).await.unwrap()
}

#[tokio::test]
async fn rows_ahead_of_a_running_row_commit() {
    if let Ok(path) = std::env::var(fg_link::WORKER_ENV) {
        return serve(fg_link::Link::dial(path.as_ref()).await.unwrap()).await;
    }
    let s = fg_testkit::TempStore::default();
    let gate = s.dir.path().join("gate");
    unsafe { std::env::set_var(GATE, &gate) }; // the workers inherit it
    let p = open(&s, "rows_ahead_of_a_running_row_commit").await;
    let id: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("r{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    p.define("t", RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()).await.unwrap();
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("gated", Key([6; 16]), "rust-test", "gated"), &["x"]);
    let job = p.run(&g).await.unwrap();
    let done = async || {
        let q = "SELECT CAST(count(y) AS VARCHAR) FROM t";
        p.sql(q).await.unwrap()[0].column(0).as_string::<i32>().value(0).parse::<i64>().unwrap()
    };
    fg_testkit::eventually(std::time::Duration::from_secs(10), async || done().await >= 5).await;
    std::fs::write(&gate, "").unwrap();
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
    assert_eq!(done().await, 10);
}

#[tokio::test]
async fn oom_sources_classify_alike() {
    if let Ok(path) = std::env::var(fg_link::WORKER_ENV) {
        return serve(fg_link::Link::dial(path.as_ref()).await.unwrap()).await;
    }
    for entry in ["memory_error", "cuda", "sigkill"] {
        let s = fg_testkit::TempStore::default();
        let sizes = s.dir.path().join("sizes");
        std::fs::write(&sizes, "").unwrap();
        unsafe { std::env::set_var(SIZES, &sizes) }; // the workers inherit it
        let p = open(&s, TEST).await;
        let (id, x): (ArrayRef, ArrayRef) = (
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        );
        p.define("t", RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()).await.unwrap();
        let mut op = OpSpec::new("double", Key([7; 16]), "rust-test", entry);
        op.exec.batch = Some(BatchSpec { max_items: 4, max_cost: None, cost: None, max_wait_ms: 0 });
        let mut g = GraphSpec::default();
        g.column("t", "y", &op, &["x"]);
        let job = p.run(&g).await.unwrap();
        assert_eq!(p.wait(&job).await.unwrap(), JobState::Partial, "{entry}");
        let agg = async |q: &str| p.sql(q).await.unwrap()[0].column(0).as_string::<i64>().value(0).to_owned();
        let y = "SELECT string_agg(coalesce(CAST(y AS VARCHAR), '-'), ' ' ORDER BY _pos) FROM t";
        assert_eq!(agg(y).await, "2 4 6 -", "{entry}: the batch splits and its siblings keep their values");
        let error = agg("SELECT string_agg(concat(_id, ' ', error_type), ',') FROM fg.errors").await;
        let kind = if entry == "sigkill" { "OutOfMemory" } else { "MemoryError" }; // killed or raised
        assert_eq!(error, format!("d {kind}"), "{entry}");
        let calls = std::fs::read_to_string(&sizes).unwrap();
        assert_eq!(calls.lines().next(), Some("1,2,3,4"), "{entry}: the whole batch is called first");
        assert_eq!(calls.lines().filter(|c| *c == "4").count(), 1, "{entry}: a single row's OOM is final");
    }
}
