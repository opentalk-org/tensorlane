//! Files outside the store as inputs, and what happens when they change.
use tl_core::Error;
use tl_types::RunStatus;

use crate::rig::{Rig, compile};

const FILE: &str = "project/data/orders.jsonl";
const SOURCE: &str = "type Order {
  x: int
  note: str?
}
let orders: Order = jsonl(\"data/orders.jsonl\")
let twice = double(orders.x)
";

fn write(rig: &Rig, lines: &str) {
    let file = rig.dir.path().join(FILE);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, lines).unwrap();
}

async fn doubled(rig: &Rig) -> Vec<i64> {
    rig.ints("SELECT value FROM \"a.tlane:twice\" ORDER BY _pos").await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_read_again_only_after_it_changed() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let missing = rig.submit(&source, None).await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");

    write(&rig, "{\"x\": 1, \"note\": \"first\"}\n{\"x\": 2}\n");
    let first = rig.run(&source).await;
    let errors = rig.texts("SELECT message FROM errors").await;
    assert_eq!((first.status, errors), (RunStatus::Succeeded, vec![]));
    assert_eq!(doubled(&rig).await, [2, 4]);
    assert_eq!(rig.ints("SELECT x FROM \"a.tlane:orders\" WHERE note IS NULL").await, [2]);

    let warm = rig.run(&source).await;
    assert_eq!((warm.commit, warm.dispatched_units), (first.commit, 0));
    assert_eq!((warm.payload_gets, warm.payload_puts), (0, 0));

    write(&rig, "{\"x\": 5}\n{\"x\": 2}\n{\"x\": 7}\n");
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(doubled(&rig).await, [10, 4, 14]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_file_arrives_whole_and_in_order() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let note = "n".repeat(100);
    let lines: Vec<_> = (0..60_000).map(|x| format!("{{\"x\": {x}, \"note\": \"{note}\"}}")).collect();
    // The last line needs no end.
    write(&rig, &lines.join("\n"));
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    let wrong = "SELECT count(*) FROM \"a.tlane:orders\" WHERE x <> _pos OR length(note) <> 100";
    assert_eq!(rig.ints(wrong).await, [0]);
    assert_eq!(rig.ints("SELECT count(*) FROM \"a.tlane:twice\"").await, [60_000]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_does_not_publish_what_it_read_from_an_older_file() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    write(&rig, "{\"x\": 1}\n");
    let first = rig.run(&source).await;

    write(&rig, "{\"x\": 2}\n");
    let file = rig.dir.path().join(FILE);
    rig.calls.set("double", move |x| {
        std::fs::write(&file, "{\"x\": 3}\n").unwrap();
        Ok(vec![x * 2])
    });
    let stale = rig.submit(&source, None).await;
    assert!(matches!(stale, Err(Error::PlanStale)), "{stale:?}");
    assert_eq!(rig.head().await, first.commit);
    assert_eq!(doubled(&rig).await, [2]);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(doubled(&rig).await, [6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_nobody_allowed_or_can_read_stops_the_plan() {
    let rig = Rig::new();
    let read = |file: &str| {
        compile(&rig.engine, &format!("let orders: int = {file}\nlet a = double(orders.value)\n"))
    };
    let outside = rig.submit(&read("jsonl(\"file:///etc/hosts\")"), None).await;
    assert!(matches!(outside, Err(Error::PermissionDenied(_))), "{outside:?}");
    let format = rig.submit(&read("parquet(\"data/orders.parquet\")"), None).await;
    assert!(matches!(format, Err(Error::Planning(_))), "{format:?}");
}
