//! An actor of an upstream project continues here from its calls there.
use super::origins::{mount, publish};
use super::pairs::values;
use super::*;

const CLASSES: &str = "\
class Sum:
    def __init__(self, start: int) -> None:
        self.total = start
    def __call__(self, x: int) -> int:
        self.total += x
        return self.total
class Quiet:
    def __init__(self) -> None:
        self.total = 0
    def __call__(self, x: int) -> int:
        self.total += x
        return 0 if x > 50 else self.total
";
const EXTERNAL: &str = "from \"ops.py\" import Sum, Quiet\nexternal xs: { key id: int, x: int }\n";

fn append(host: &Host, table: &str, rows: &str) {
    let path = host.project.path().join("rows.ndjson");
    fs::write(&path, rows).unwrap();
    let input = fs::File::open(&path).unwrap();
    output(host.cli().args(["edit", table, "upsert", "--json"]).stdin(input));
    fs::remove_file(path).unwrap();
}

/// An upstream project whose table `xs` has the values 100 and 200.
fn upstream(flow: &str) -> Host {
    let host = starter();
    let dir = host.project.path();
    fs::write(dir.join("ops.py"), CLASSES).unwrap();
    fs::write(dir.join(FILE), format!("{EXTERNAL}{flow}\n")).unwrap();
    output(host.cli().args(["check", "--update-lock"]));
    append(&host, &format!("{FILE}:xs"), "{\"id\":0,\"x\":100}\n{\"id\":1,\"x\":200}\n");
    host
}

fn run(host: &Host, body: &str) -> serde_json::Value {
    let flow = format!("import \"@shared/pipeline.tlane\" as d\n{body}\n");
    fs::write(host.project.path().join(FILE), flow).unwrap();
    let run = preview(host.cli().args(["run", FILE]));
    assert_eq!(run["status"], "succeeded", "{body}: {run}");
    run["completed_rows"].clone()
}

async fn stop(hosts: [&mut Host; 2]) -> Result<()> {
    for host in hosts {
        host.connect().await?;
        host.terminate().await;
    }
    Ok(())
}

#[tokio::test]
async fn an_actor_continues_from_its_upstream_calls() -> Result<()> {
    // Regression: the upstream call was replayed over an empty table here, and
    // the run succeeded with the state of a new actor.
    for kind in ["deterministic actor", "actor"] {
        let mut upstream = upstream(&format!("{kind} acc=Sum(start=1000)\nlet first=acc(xs.x)"));
        let mut consumer = starter();
        publish(&upstream);
        mount(&consumer, &upstream);
        let calls = "let ys=[5,6]\nlet second=d.acc(ys.value)\nlet third=d.acc(second.value)";
        run(&consumer, calls);
        assert_eq!(values(&consumer, "second"), json!([1305, 1311]), "{kind}");
        assert_eq!(values(&consumer, "third"), json!([2616, 3927]), "{kind}");
        run(&consumer, "let second=d.acc(d.first.value)");
        assert_eq!(values(&consumer, "second"), json!([2400, 3700]), "{kind}");
        stop([&mut upstream, &mut consumer]).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_copied_actor_state_follows_the_upstream_calls() -> Result<()> {
    let mut upstream = upstream("deterministic actor acc=Quiet()\nlet first=acc(xs.x)");
    let mut consumer = starter();
    publish(&upstream);
    mount(&consumer, &upstream);
    let call = "let ys=[5,6]\nlet second=d.acc(ys.value)";
    run(&consumer, call);
    assert_eq!(values(&consumer, "second"), json!([305, 311]));

    // Another upstream commit with the same state is no reason to run again.
    let flow = fs::read_to_string(upstream.project.path().join(FILE)).unwrap();
    fs::write(upstream.project.path().join(FILE), format!("{flow}let other=[1]\n")).unwrap();
    publish(&upstream);
    assert_eq!(run(&consumer, call), 0);

    // The copied state outlives a collection, also as the base of an edit.
    output(consumer.cli().args(["gc"]));
    run(&consumer, "let ys=[7]\nlet second=d.acc(ys.value)");
    assert_eq!(values(&consumer, "second"), json!([307]));

    // The state counts, although the upstream call returns equal rows.
    append(&upstream, &format!("{FILE}:xs"), "{\"id\":1,\"x\":300}\n");
    output(upstream.cli().args(["run", FILE]));
    run(&consumer, call);
    assert_eq!(values(&consumer, "second"), json!([405, 411]));
    stop([&mut upstream, &mut consumer]).await
}

#[tokio::test]
async fn equal_upstream_actors_and_loops_keep_their_own_states() -> Result<()> {
    let flow = r#"
let one=[1]
let seed=[2]
deterministic actor a=Sum(start=1000)
deterministic actor b=Sum(start=1000)
let first=a(xs.x)
let small=b(one.value)
deterministic actor c=Sum(start=0)
let looped=loop(max_iters=2) {
  let state=[...seed,...low]
  let low=c(state.value)
  return low
}"#;
    let mut upstream = upstream(flow);
    let mut consumer = starter();
    publish(&upstream);
    mount(&consumer, &upstream);
    // An equal actor of this project takes no number away from those above.
    let own = "from \"@shared/ops.py\" import Sum\ndeterministic actor mine=Sum(start=1000)\nlet ys=[5]\n";
    run(
        &consumer,
        &format!("{own}let m=mine(ys.value)\nlet x=d.a(ys.value)\nlet y=d.b(ys.value)\nlet z=d.c(ys.value)"),
    );
    assert_eq!(values(&consumer, "m"), json!([1005]));
    assert_eq!(values(&consumer, "x"), json!([1305]));
    assert_eq!(values(&consumer, "y"), json!([1006]));
    // The loop added 2, then 2 and its own row 2.
    assert_eq!(values(&consumer, "z"), json!([11]));
    stop([&mut upstream, &mut consumer]).await
}

#[tokio::test]
async fn a_temporary_upstream_call_leaves_no_state() -> Result<()> {
    let mut upstream = upstream("actor acc=Sum(start=1000)\ntemp let first=acc(xs.x)\nlet kept=[1]");
    let mut consumer = starter();
    publish(&upstream);
    mount(&consumer, &upstream);
    let flow = "import \"@shared/pipeline.tlane\" as d\nlet ys=[5]\nlet second=d.acc(ys.value)\n";
    fs::write(consumer.project.path().join(FILE), flow).unwrap();
    let out = consumer.cli().args(["run", FILE]).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && text.contains("first, which is temp there"), "{text}");
    stop([&mut upstream, &mut consumer]).await
}
