//! What an embedded project holds goes with its last handle, as a Python `Project` drops it from
//! outside the runtime: worker processes, memfd arenas, the catalog's descriptors, the host socket
//! and its temp entries. One test in its own binary, so the whole process is its to inspect.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, wire::Mark, wire::Msg, wire::Rpc};
use std::{path::Path, sync::Arc, time::Duration};

/// Serves `y = x` and exits, when re-executed as a worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            while let Ok(Some(Msg::Call(call))) = s.recv().await {
                let y = RecordBatch::try_from_iter([("y", call.args.column(0).clone())]).unwrap();
                s.send(Msg::Batch(y)).await.unwrap();
                s.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

/// Live child processes, open descriptors (sockets and pipes by kind) and `dir`'s entries.
type Held = (Vec<String>, Vec<String>, Vec<String>);

fn held(dir: &Path) -> Held {
    let me = std::process::id().to_string();
    let parent = |p: &std::fs::DirEntry| {
        let stat = std::fs::read_to_string(p.path().join("stat")).unwrap_or_default();
        let fields: Vec<&str> = stat.rsplit_once(") ").map_or(vec![], |s| s.1.split(' ').collect());
        fields.len() > 1 && fields[0] != "Z" && fields[1] == me
    };
    let proc = std::fs::read_dir("/proc").unwrap().flatten();
    let children = proc.filter(parent).map(|p| p.file_name().to_string_lossy().into_owned()).collect();
    let fds = std::fs::read_dir("/proc/self/fd").unwrap().flatten();
    let kind = |t: String| t.split_once(":[").map_or(t.clone(), |k| k.0.to_owned()); // socket:[1] → socket
    let fds = fds.filter_map(|f| std::fs::read_link(f.path()).ok()).map(|t| kind(t.display().to_string()));
    let mut fds: Vec<String> = fds.filter(|t| !t.starts_with("/proc")).collect();
    fds.sort();
    let mut entries: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    (children, fds, entries)
}

/// Waits up to 5 s for `done` over what the process holds; what it holds then.
fn settled(dir: &Path, done: impl Fn(&Held) -> bool) -> Held {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !done(&held(dir)) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    held(dir)
}

#[test]
fn dropping_the_last_handle_frees_what_the_project_held() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(worker());
    let (tmp, stores) = (fg_testkit::TempStore::default().dir, fg_testkit::TempStore::default().dir);
    // SAFETY: set before any other thread of this test reads the environment.
    unsafe { std::env::set_var("TMPDIR", tmp.path()) };
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), "dropping_the_last_handle_frees_what_the_project_held".into()];
    let ran = |store: &str| {
        rt.block_on(async {
            let mut config = Config::at(&stores.path().join(store).display().to_string()).await.unwrap();
            config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv: argv.clone() }];
            let p = Embed::open(config).await.unwrap();
            let id: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("k{i}"))));
            let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
            let rows = RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
            p.rpc(
                Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true },
                vec![rows],
            )
            .await
            .unwrap();
            let mut g = GraphSpec::default();
            g.column("t", "y", &OpSpec::new("f", Key([1; 16]), "rust-test", "f"), &["x"]);
            let job = p.run(&g).await.unwrap();
            p.wait(&job).await.unwrap();
            p
        })
    };
    let before = held(tmp.path());
    let p = ran("a");
    assert!(held(tmp.path()).0.len() > before.0.len(), "a worker ran");
    drop(p); // outside the runtime, as Python drops its last `Project`
    let after = settled(tmp.path(), |h| *h == before);
    assert_eq!(after, before, "children, descriptors and temp entries after the drop");
    // At interpreter exit (`atexit`) a live handle stops hosting: workers and temp entries go.
    let p = ran("b");
    fg_embed::close_all();
    let after = settled(tmp.path(), |h| (&h.0, &h.2) == (&before.0, &before.2));
    assert_eq!((after.0, after.2), (before.0, before.2), "children and temp entries after close_all");
    drop(p);
}
