//! A project with its store, a worker, and the engine over both.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_util::TryStreamExt;
use tempfile::TempDir;
use tl_api::Query;
use tl_core::Result;
use tl_engine::{
    EditSource, Engine, EngineBuilder, EngineConfig, EngineStores, LocalEngine, RunOutcome, RunSubmission,
    StoresConfig,
};
use tl_graph::{Compilation, Field, TypeSpec};
use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig, Objects};
use tl_refs::{ObjectRefs, Refs, RefsBackend};
use tl_run::{Caller, GitRun, StoreId};
use tl_source::InMemoryVfs;
use tl_storage::{PeerFetcher, SlabConfig, StorageConfig};
use tl_tables::EditOp;
use tl_types::TargetKey;

use super::worker::{Calls, Worker};

pub const OPS: &str = "from typing import Iterator
def double(x: int) -> int: return x * 2
def inc(x: int) -> int: return x + 1
def picky(x: int) -> int: return x
def slow(x: int) -> int: return x
def count_to(x: int) -> Iterator[int]: yield x
def strict(x: int) -> int:
    from pathlib import Path
    here = Path(__file__).parent
    with (here / 'asked').open('a') as log: print(x, file=log)
    if str(x) in (here / 'refused').read_text().split(): raise ValueError(f'cannot take {x}')
    return x
def total(items: Iterator[int]) -> int: return sum(items)
def noted(items: list[int]) -> int:
    from pathlib import Path
    here = Path(__file__).parent
    with (here / 'asked').open('a') as log: print(sum(items), file=log)
    return int((here / 'turn').read_text())
def tally(items: list[int]) -> int: return noted(items) + sum(items)
def repeat(items: list[int]) -> list[int]:
    turn = noted(items)
    return [turn + x for x in items]
";

pub fn objects(dir: &Path) -> Arc<dyn Objects> {
    let config = LocalObjectsConfig { root: dir.join("store"), lock_dir: dir.join("locks") };
    Arc::new(LocalObjects::open(config).unwrap())
}

pub fn stores(
    dir: &Path,
    objects: Arc<dyn Objects>,
    refs: Arc<dyn Refs>,
    peers: Option<Arc<dyn PeerFetcher>>,
) -> EngineStores {
    let slab = SlabConfig {
        dir: dir.join("slab"),
        store_id: StoreId("store".into()),
        max_bytes: 0,
        ring_files: 4,
        segment_bytes: 4 << 20,
    };
    let project = dir.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let inputs = InputFiles::default().allow("", Arc::new(LocalObjects::read_only(&project).unwrap()));
    let scratch = dir.join("scratch");
    EngineStores::open(StoresConfig {
        objects,
        refs,
        storage: StorageConfig { slab },
        peers,
        inputs,
        scratch,
    })
    .unwrap()
}

pub fn engine_config() -> EngineConfig {
    EngineConfig {
        store_id: StoreId("store".into()),
        refs_backend: RefsBackend::Object,
        local_socket_dir: "sockets".into(),
    }
}

pub fn caller() -> Caller {
    Caller::unlimited("tester", StoreId("store".into()))
}

pub struct Rig {
    pub dir: Arc<TempDir>,
    pub calls: Calls,
    pub engine: LocalEngine,
}

impl Rig {
    pub fn new() -> Self {
        Self::with(|builder| builder)
    }

    pub fn with(more: impl FnOnce(EngineBuilder) -> EngineBuilder) -> Self {
        Self::reopen(Arc::new(tempfile::tempdir().unwrap()), Calls::usual(), more)
    }

    /// Another process over the same store.
    pub fn reopen(
        dir: Arc<TempDir>,
        calls: Calls,
        more: impl FnOnce(EngineBuilder) -> EngineBuilder,
    ) -> Self {
        let refs = Arc::new(ObjectRefs::new(objects(dir.path())));
        Self::over(dir, calls, refs, more)
    }

    /// A process with refs of its own choice.
    pub fn over(
        dir: Arc<TempDir>,
        calls: Calls,
        refs: Arc<dyn Refs>,
        more: impl FnOnce(EngineBuilder) -> EngineBuilder,
    ) -> Self {
        let code = dir.path().join("code");
        std::fs::create_dir_all(&code).unwrap();
        std::fs::write(code.join("ops.py"), OPS).unwrap();
        let stores = stores(dir.path(), objects(dir.path()), refs, None);
        let worker = Arc::new(Worker::new("local", &stores, &calls, dir.path()));
        let engine = more(LocalEngine::builder(engine_config(), stores, worker)).build().unwrap();
        Self { dir, calls, engine }
    }

    /// Values that `strict` fails for from now on.
    pub fn refuse(&self, values: &str) {
        std::fs::write(self.dir.path().join("code/refused"), values).unwrap();
    }

    /// What `tally` and `repeat` add to their results from now on.
    pub fn turn(&self, turn: i64) {
        std::fs::write(self.dir.path().join("code/turn"), turn.to_string()).unwrap();
    }

    /// Arguments of `strict` since the last question, and the sums of those of `tally` and `repeat`.
    pub fn asked(&self) -> Vec<i64> {
        let log = self.dir.path().join("code/asked");
        let mut asked: Vec<_> =
            std::fs::read_to_string(&log).unwrap().lines().map(|x| x.parse().unwrap()).collect();
        std::fs::write(log, "").unwrap();
        asked.sort_unstable();
        asked
    }

    pub async fn run(&self, source: &Compilation) -> RunOutcome {
        self.submit(source, None).await.unwrap()
    }

    pub async fn submit(&self, source: &Compilation, cache: Option<&str>) -> Result<RunOutcome> {
        self.engine.run(submission(cache), source).await
    }

    pub async fn sql(&self, statement: &str) -> Vec<RecordBatch> {
        self.try_sql(statement).await.unwrap_or_else(|error| panic!("{statement}: {error}"))
    }

    pub async fn try_sql(&self, statement: &str) -> Result<Vec<RecordBatch>> {
        let query = Query { statement: statement.into(), parameters: Default::default() };
        self.engine.sql(&caller(), "main", &query).await?.try_collect().await
    }

    pub async fn ints(&self, statement: &str) -> Vec<i64> {
        ints(&self.sql(statement).await)
    }

    pub async fn texts(&self, statement: &str) -> Vec<String> {
        let pages = self.sql(statement).await;
        let text = |page: &RecordBatch| {
            let column = arrow_text(page.column(0));
            column.into_iter().map(Option::unwrap_or_default).collect::<Vec<_>>()
        };
        pages.iter().flat_map(text).collect()
    }

    pub async fn head(&self) -> Option<String> {
        self.texts("SELECT commit_id FROM refs WHERE name = 'main'").await.pop()
    }

    /// Everything in the store.
    pub async fn keys(&self) -> Vec<String> {
        let entries = self.engine.stores().objects().list("", None, 10_000).await.unwrap();
        entries.into_iter().map(|entry| entry.key).collect()
    }

    pub async fn append(&self, target: &TargetKey, values: impl IntoIterator<Item = i64>) -> String {
        self.engine
            .edit(&caller(), "main", &integers(target), &[EditOp::Append(numbers(values))])
            .await
            .unwrap()
    }
}

fn arrow_text(column: &ArrayRef) -> Vec<Option<String>> {
    if let Some(column) = column.as_string_opt::<i32>() {
        return column.iter().map(|text| text.map(str::to_owned)).collect();
    }
    column.as_string_view().iter().map(|text| text.map(str::to_owned)).collect()
}

pub fn ints(pages: &[RecordBatch]) -> Vec<i64> {
    pages.iter().flat_map(|page| page.column(0).as_primitive::<Int64Type>().values().to_vec()).collect()
}

/// Rows of a table with the only column `x`.
pub fn numbers(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    RecordBatch::try_from_iter([("x", values)]).unwrap()
}

pub fn submission(cache: Option<&str>) -> RunSubmission {
    RunSubmission {
        caller: caller(),
        branch: "main".into(),
        targets: Vec::new(),
        git: GitRun::default(),
        cache: cache.map(str::to_owned),
        expected_plan_hash: None,
        detach: false,
        force_commit_on_hit: false,
        secrets: Default::default(),
    }
}

/// Compile `a.tlane`, whose sources all have an ID.
pub fn compile(engine: &LocalEngine, source: &str) -> Compilation {
    compile_with(engine, source, OPS)
}

pub fn compile_with(engine: &LocalEngine, source: &str, ops: &str) -> Compilation {
    let mut vfs = InMemoryVfs::default();
    vfs.add("ops.py", ops);
    vfs.add(
        "a.tlane",
        format!("from \"ops.py\" import double, inc, picky, slow, strict, count_to, total, tally, repeat\n{source}"),
    );
    let id = "0123456789abcdef".repeat(4);
    let root = format!("[roots.\"a.tlane:numbers\"]\nid = \"{id}\"\nschema = \"{id}\"\n");
    vfs.add("tl.lock", root);
    for (path, types) in tl_lang::generate(&vfs).unwrap() {
        vfs.add(&path, types);
    }
    engine.compile(&vfs).unwrap()
}

pub fn target(source: &Compilation, table: &str) -> TargetKey {
    TargetKey::from(source.names.tables[&format!("a.tlane:{table}")].row.target())
}

/// The source `numbers`, if its only column is `x`.
pub fn integers(target: &TargetKey) -> EditSource {
    let schema = vec![Field::new("x", TypeSpec::Int)];
    EditSource { name: "a.tlane:numbers".into(), target: target.clone(), schema }
}

pub fn editable(source: &Compilation, table: &str) -> EditSource {
    EditSource::find(&source.names, &format!("a.tlane:{table}")).unwrap()
}

/// Fail instead of hanging.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), future).await.expect("took too long")
}

/// Wait for a ref to appear.
pub async fn appears(rig: &Rig, key: &str) -> bytes::Bytes {
    soon(async {
        loop {
            if let Some(body) = rig.engine.stores().refs().get(key).await.unwrap().body {
                return body;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}
