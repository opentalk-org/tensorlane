//! Actor methods of the Python SDK whose input arrives while they run.
mod support;

use std::sync::Arc;

use futures_util::{StreamExt, stream};
use support::{compute, soon};
use tempfile::TempDir;
use tl_core::Map;
use tl_exec::Feed;
use tl_graph::{ComputeShape, OpKind, Runtime};
use tl_worker::{FrameMode, Launch, OpProcess, ProcessConfig, SubprocessOp};

const OPS: &str = r#"
class Counter:
    def __init__(self):
        self.total = 0
    async def twice(self, values, stop=None):
        async for value in values:
            if value == stop:
                return
            self.total += value
            yield value * 2
    def state_dict(self):
        return {"total": self.total}
    def load_state_dict(self, state):
        self.total = state["total"]
"#;

const PYTHON: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../sdks/python/.venv/bin/python");

/// A directory with the actor, or nothing where the environment does not exist.
fn source() -> Option<TempDir> {
    if !std::path::Path::new(PYTHON).exists() {
        println!("skipped: there is no {PYTHON}");
        return None;
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), OPS).unwrap();
    Some(dir)
}

fn counter(dir: &TempDir) -> SubprocessOp {
    let mut op = compute("Counter", "numbers", ComputeShape::Map1To1, Runtime::Python);
    let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
    call.file = "ops.py".into();
    op.actors = vec!["counter".into()];
    SubprocessOp::new(ProcessConfig {
        launch: Launch::python(PYTHON, dir.path()),
        operation: Arc::new(op),
        secrets: Map::new(),
        memory_bytes: 512 << 20,
        scratch_bytes: 4 << 30,
        timeout: Some(support::LIMIT),
        frames: FrameMode::default(),
        logs: false,
    })
    .unwrap()
}

#[tokio::test]
async fn a_streamed_argument_and_its_answers_pass_each_other() {
    let Some(dir) = source() else { return };
    let counter = counter(&dir);
    let start = br#"{"total":1}"#;
    // The next value exists only once the answer to the one before it has arrived.
    let call = |payload: &'static [u8], last: Option<tl_core::Error>| {
        let (sender, answers) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        let values = stream::unfold((Some(4), last, answers), |(next, mut last, mut answers)| async move {
            if let Some(value) = next {
                return Some((Ok(value.to_string().into_bytes()), (None, last, answers)));
            }
            let answer = String::from_utf8(answers.recv().await?).unwrap();
            if let Some(error) = last.take() {
                return Some((Err(error), (None, None, answers)));
            }
            let next = answer.parse::<i64>().unwrap() + 1;
            (next < 30).then(|| (Ok(next.to_string().into_bytes()), (None, None, answers)))
        });
        let yields = Box::new(move |value| {
            let sent = sender.send(value).map_err(tl_core::runtime);
            Box::pin(std::future::ready(sent)) as futures_util::future::BoxFuture<'static, _>
        });
        let feed = Feed { field: "values".into(), values: values.boxed(), yields };
        soon(counter.feed_actor("counter", Some(start), "twice", payload, feed))
    };
    // 4, 9 and 19.
    let (state, reply) = call(b"[[], {}]", None).await.unwrap();
    assert_eq!(
        (String::from_utf8(state).unwrap().replace(' ', ""), reply),
        (r#"{"total":33}"#.into(), b"null".to_vec())
    );
    // The method leaves early, while the stream has more.
    let (state, _) = call(br#"[[], {"stop": 9}]"#, None).await.unwrap();
    assert_eq!(String::from_utf8(state).unwrap().replace(' ', ""), r#"{"total":5}"#);
    let lost = call(b"[[], {}]", Some(tl_core::Error::Call("no more".into()))).await.unwrap_err();
    assert_eq!(lost, tl_core::Error::Call("no more".into()));
    let twice = call(br#"[[], {"values": 1}]"#, None).await.unwrap_err();
    assert!(twice.to_string().contains("both a value and a stream"), "{twice}");
}
