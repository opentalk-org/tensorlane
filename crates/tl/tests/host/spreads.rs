//! Spreads and loops of an upstream commit, whose calls run once per writer or
//! whose tables are not all shown.
use super::origins::{mount, publish};
use super::pairs::values;
use super::*;

#[tokio::test]
async fn an_extend_column_of_a_spread_is_read_from_the_dependency() -> Result<()> {
    // Regression: the consumer ran the upstream call again, once per writer.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "import random\n\ndef draw(n:int)->float:\n    return n+random.random()\n")
        .unwrap();
    fs::write(
        dir.join(FILE),
        r#"
from "ops.py" import draw
let a=[1,2]
let b=[100]
let both=[...a,...b]
let e=both extend { y=draw(e.value) }
"#,
    )
    .unwrap();
    publish(&upstream);
    let drawn =
        preview(upstream.cli().args(["sql", r#"SELECT y AS value FROM "pipeline.tlane:e" ORDER BY _pos"#]));
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join("ops.py"), "def same(y:float)->float:\n    return y\n").unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
from "ops.py" import same
let got=same(d.e.y)
"#,
    )
    .unwrap();
    let run = preview(consumer.cli().args(["run", FILE]));
    assert_eq!((&run["status"], &run["completed_rows"]), (&json!("succeeded"), &json!(3)));
    let drawn: Vec<_> = drawn.as_array().unwrap().iter().map(|row| row["value"].clone()).collect();
    assert_eq!(values(&consumer, "got"), json!(drawn));
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn an_upstream_spread_can_be_extended_here() -> Result<()> {
    // Regression: the call ran once per writer and its rows did not count as
    // those of the copied spread, so the column could not be read.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "def plus(n:int)->int:\n    return n+100\n").unwrap();
    fs::write(
        dir.join(FILE),
        r#"
from "ops.py" import plus
let a=[{z:1},{z:2},{z:3}]
let b=[{z:7}]
let seed=[5]
let odd=sql`SELECT z FROM ${a} WHERE z%2=1`
let t=[...odd,...b,...odd]
let more=t extend { p=plus(more.z) }
let nested=[...t,...b]
let count=loop(max_iters=2) {
  let state=[...seed,...low]
  let low=plus(state.value)
  return low
}
"#,
    )
    .unwrap();
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    let twice = "def twice(n:int)->int:\n    return n*2\ndef both(a:int,b:int)->int:\n    return a+b\n";
    fs::write(root.join("ops.py"), twice).unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
from "ops.py" import both, twice
let u=d.t extend { q=twice(u.z) }
let view=sql`SELECT z+q AS value FROM ${u}`
let paired=both(u.q,d.more.p)
let deep=d.nested extend { value=twice(deep.z) }
let last=twice(d.count.value)
"#,
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    let shown = preview(consumer.cli().args(["sql", r#"SELECT z,q FROM "pipeline.tlane:u" ORDER BY _pos"#]));
    let row = |z: i64| json!({"z": z, "q": 2 * z});
    assert_eq!(shown, json!([row(1), row(3), row(7), row(1), row(3)]));
    assert_eq!(values(&consumer, "view"), json!([3, 9, 21, 3, 9]));
    assert_eq!(values(&consumer, "paired"), json!([103, 109, 121, 103, 109]));
    assert_eq!(values(&consumer, "deep"), json!([2, 6, 14, 2, 6, 14]));
    assert_eq!(values(&consumer, "last"), json!([210, 410]));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn own_values_that_an_upstream_project_declares_too_are_made_here() -> Result<()> {
    // Regression: a constant, view or spread that equals an upstream one which
    // never ran there made every run fail with "missing required snapshot".
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "def plus(n:int,k:int)->int:\n    return n+k\n").unwrap();
    fs::write(dir.join(FILE), "let t=[3,6]\n").unwrap();
    let unused = "import \"pipeline.tlane\" as p\nlet rate=5\nlet big=sql`SELECT value FROM ${p.t} WHERE value>3`\nlet twice=[...p.t,...p.t]\n";
    fs::write(dir.join("unused.tlane"), unused).unwrap();
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join("ops.py"), "def plus(n:int,k:int)->int:\n    return n+k\n").unwrap();
    let flow = r#"
import "@shared/pipeline.tlane" as d
import "@shared/unused.tlane" as u
from "ops.py" import plus
let mine=5
let big=sql`SELECT value FROM ${d.t} WHERE value>3`
let twice=[...d.t,...d.t]
let a=plus(d.t.value,k=mine)
let b=plus(big.value,k=1)
let c=plus(twice.value,k=2)
"#;
    fs::write(root.join(FILE), flow).unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "a"), json!([8, 11]));
    assert_eq!(values(&consumer, "b"), json!([7]));
    assert_eq!(values(&consumer, "c"), json!([5, 8, 5, 8]));

    // The upstream value itself has no copy, and is not made here.
    fs::write(
        root.join(FILE),
        format!("{flow}let e=plus(d.t.value,k=u.rate)\n").replace("let mine=5", "let mine=4"),
    )
    .unwrap();
    let out = consumer.cli().args(["run", FILE]).output().unwrap();
    assert!(!out.status.success(), "{out:?}");
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}
