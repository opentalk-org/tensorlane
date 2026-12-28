//! Tables of one upstream commit read side by side with each other and with
//! calls of the consumer.
use super::origins::{URL, mount, publish, save};
use super::*;

pub(super) fn values(host: &Host, table: &str) -> serde_json::Value {
    let query = format!("SELECT value FROM \"{FILE}:{table}\" ORDER BY _pos");
    let rows = preview(host.cli().args(["sql", &query]));
    rows.as_array().unwrap().iter().map(|row| row["value"].clone()).collect()
}

#[tokio::test]
async fn a_filtered_dependency_pairs_with_its_source() -> Result<()> {
    // Regression: each copy got a row domain of its own, so the run failed
    // with "input is outside the driver domain".
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    let double = "def double(n:int)->int:\n    return n*2\n";
    fs::write(dir.join("ops.py"), double).unwrap();
    fs::write(
        dir.join(FILE),
        r#"
from "ops.py" import double
let nums=[{x:1,g:"a"},{x:2,g:"b"},{x:3,g:"c"},{x:4,g:"d"}]
let twice=double(nums.x)
let big=sql`SELECT x, g FROM ${nums} WHERE x>1`
let odd=sql`SELECT x, g FROM ${big} WHERE x%2=1`
let after=double(big.x)
"#,
    )
    .unwrap();
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(
        root.join("ops.py"),
        format!("{double}def join(x:int,g:str)->str:\n    return f'{{x}}{{g}}'\n"),
    )
    .unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
from "ops.py" import join
let source=join(d.nums.x,d.big.g)
let mapped=join(d.twice.value,d.big.g)
let both=join(d.twice.value,d.odd.g)
let within=join(d.after.value,d.odd.g)
"#,
    )
    .unwrap();
    // Each alone and then all at once: the copies can lack the source.
    for table in ["within", "both", "mapped", "source"] {
        let target = format!("{FILE}:{table}");
        assert_eq!(preview(consumer.cli().args(["run", &target]))["status"], "succeeded", "{table}");
    }
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "source"), json!(["2b", "3c", "4d"]));
    assert_eq!(values(&consumer, "mapped"), json!(["4b", "6c", "8d"]));
    assert_eq!(values(&consumer, "both"), json!(["6c"]));
    assert_eq!(values(&consumer, "within"), json!(["6c"]));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_large_filtered_dependency_and_an_equal_call_of_its_own() -> Result<()> {
    // Regression: more than 8192 rows with holes did not fit one message. And
    // a call was taken for the table of an upstream file that never ran.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    let ops =
        "def seq(n:int)->list[int]:\n    return list(range(n))\ndef double(n:int)->int:\n    return n*2\n";
    fs::write(dir.join("ops.py"), ops).unwrap();
    fs::write(
        dir.join(FILE),
        "from \"ops.py\" import seq\nlet samples=[1,2,3]\nlet all=seq(n=11000)\nlet some=sql`SELECT value FROM ${all} WHERE value%5<>1`\n",
    )
    .unwrap();
    let unused =
        "import \"pipeline.tlane\" as p\nfrom \"ops.py\" import double\nlet twin=double(p.samples.value)\n";
    fs::write(dir.join("unused.tlane"), unused).unwrap();
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join("ops.py"), ops).unwrap();
    fs::write(
        root.join(FILE),
        "import \"@shared/pipeline.tlane\" as d\nfrom \"ops.py\" import double\nlet twin=double(d.samples.value)\nlet some=double(d.some.value)\n",
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "twin"), json!([2, 4, 6]));
    let expected: Vec<i64> = (0..11000).filter(|n| n % 5 != 1).map(|n| n * 2).collect();
    assert_eq!(values(&consumer, "some"), json!(expected));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

fn append(host: &Host, row: &str) {
    use std::io::Write;
    let mut child = host
        .cli()
        .args(["edit", &format!("{FILE}:orders"), "append"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(row.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
}

#[tokio::test]
async fn an_outdated_table_does_not_block_its_neighbours() -> Result<()> {
    // Regression: every table of the dependency answered PlanStale.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    let ops = "def once()->int:\n    return 7\ndef triple(n:int)->int:\n    return n*3\n";
    fs::write(dir.join("ops.py"), ops).unwrap();
    fs::write(
        dir.join(FILE),
        "from \"ops.py\" import once, triple\nexternal orders: { key id: int, amount: int }\nlet totals=triple(orders.amount)\nlet rate=once()\n",
    )
    .unwrap();
    preview(upstream.cli().args(["check", "--update-lock"]));
    append(&upstream, "{\"id\":1,\"amount\":10}\n");
    publish(&upstream);
    append(&upstream, "{\"id\":2,\"amount\":20}\n");
    let rate = format!("{FILE}:rate");
    assert_eq!(preview(upstream.cli().args(["run", &rate]))["status"], "succeeded");
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(
        root.join(FILE),
        "import \"@shared/pipeline.tlane\" as d\nlet rate=[...d.rate]\nlet orders=[...d.orders pick { amount as value }]\n",
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "rate"), json!([7]));
    assert_eq!(values(&consumer, "orders"), json!([10, 20]));
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_retried_dependency_serves_its_consumers() -> Result<()> {
    // Regression: the results were filed under the commit of the failed run,
    // which no consumer pins.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    let outage = tempfile::tempdir().unwrap();
    let flag = outage.path().join("outage");
    fs::write(
        dir.join("ops.py"),
        format!(
            "import os\ndef plus(x:int)->int:\n    if x==2 and os.path.exists({:?}):\n        raise ValueError('outage')\n    return x+1\n",
            flag.to_str().unwrap()
        ),
    )
    .unwrap();
    fs::write(dir.join(FILE), "from \"ops.py\" import plus\nlet nums=[1,2,3]\nlet answer=plus(nums.value)\n")
        .unwrap();
    save(&upstream);
    fs::write(&flag, "").unwrap();
    let failed = upstream.cli().args(["run", FILE, "--json"]).output().unwrap();
    assert!(!failed.status.success(), "{failed:?}");
    // The second attempt must keep the origin of the first through a third.
    let failed = upstream.cli().args(["retry", "--json"]).output().unwrap();
    assert!(!failed.status.success(), "{failed:?}");
    fs::remove_file(&flag).unwrap();
    assert_eq!(preview(upstream.cli().args(["retry"]))["status"], "succeeded");
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join(FILE), "import \"@shared/pipeline.tlane\" as d\nlet got=[...d.answer]\n").unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "got"), json!([2, 3, 4]));
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

/// A retry must remount the exact archived override, never the checkout or
/// the lock. The edited checkout below would succeed, the archive fails again.
#[tokio::test]
async fn overridden_failure_retries_from_the_archived_checkout() -> Result<()> {
    let upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join(FILE), "let samples=[73,11]\n").unwrap();
    git(&upstream, &["add", "."]);
    let root = consumer.project.path().to_owned();
    let pin = format!("[deps.shared]\ngit='{URL}'\nrev='published'\n");
    fs::write(root.join("tl.toml"), &pin).unwrap();
    fs::write(root.join("tl.lock"), format!("{pin}sha='{}'\n", "a".repeat(40))).unwrap();
    let check = r#"
def check(value: int) -> int:
    if value == 73:
        raise ValueError("rejected")
    return value
"#;
    fs::write(root.join("check.py"), check).unwrap();
    let source = r#"
import "@shared/pipeline.tlane" as d
from "check.py" import check
let checked=check(d.samples.value)
"#;
    fs::write(root.join(FILE), source).unwrap();
    let config = root.join("tl.local.toml");
    let local = format!("[deps.override]\nshared={{path={dir:?}}}");
    fs::write(&config, &local).unwrap();
    let failed = |args: &[&str]| {
        let result = consumer.cli().args(args).arg("--json").output().unwrap();
        assert!(!result.status.success(), "{args:?} {result:?}");
        serde_json::from_slice::<Value>(&result.stdout).unwrap()
    };
    let target = "pipeline.tlane:checked";
    let first = failed(&["run", target]);
    // Row 11 succeeds, so the original run preserves it as a partial result.
    assert_eq!(first["status"], "partial");
    let run_id = first["run_id"].as_str().unwrap().to_owned();
    fs::remove_file(&config).unwrap();
    fs::write(dir.join(FILE), "let samples=[11]\n").unwrap();
    let retried = failed(&["retry", &run_id]);
    // Row 73 raises again under the archived source; row 11 stays salvaged.
    assert_eq!(retried["status"], "partial");
    assert_ne!(retried["run_id"], first["run_id"]);
    assert!(!reject(consumer.cli().args(["--locked", "plan", target])).is_empty());
    fs::write(&config, &local).unwrap();
    assert_eq!(preview(consumer.cli().args(["run", target]))["status"], "succeeded");
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_dependency_gives_all_rows_and_its_own_names() -> Result<()> {
    // Regression: a call on `all` ran on each table that it spreads. The
    // project keeps no rows of a `temp` one, and those were lost without an
    // error. Tables of equal content took the column names of one of them:
    // "incomplete dependency port".
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "def triple(n:int)->int:\n    return n*3\n").unwrap();
    fs::write(
        dir.join(FILE),
        r#"
from "ops.py" import triple
external src: { key id: int, n: int }
let more=[100]
temp let part=triple(src.n)
let all=[...part, ...more]
let low=sql`SELECT n AS x, id AS y FROM ${src} WHERE n>50`
let high=sql`SELECT n AS y, id AS x FROM ${src} WHERE n>60`
"#,
    )
    .unwrap();
    preview(upstream.cli().args(["check", "--update-lock"]));
    let mut child = upstream
        .cli()
        .args(["edit", &format!("{FILE}:src"), "append"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        child.stdin.take().unwrap().write_all(b"{\"id\":1,\"n\":1}\n{\"id\":2,\"n\":2}\n").unwrap();
    }
    assert!(child.wait().unwrap().success());
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join("ops.py"), "def plus(n:int)->int:\n    return n+1\n").unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
from "ops.py" import plus
let got=plus(d.all.value)
let same=[...d.all]
let low=[...d.low]
let high=plus(d.high.y)
"#,
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "same"), json!([3, 6, 100]));
    assert_eq!(values(&consumer, "got"), json!([4, 7, 101]));
    assert_eq!(values(&consumer, "high"), json!([]));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_filter_reads_beside_the_derived_columns_of_its_source() -> Result<()> {
    // Regression: "input is outside the driver domain". And a table with a
    // `temp` helper column was not offered to consumers at all.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "def triple(n:int)->int:\n    return n*3\n").unwrap();
    fs::write(
        dir.join(FILE),
        r#"
from "ops.py" import triple
let nums=[1,2,3,4]
let big=sql`SELECT value AS n FROM ${nums} WHERE value%2=0`
let more=nums extend { fee=triple(more.value) }
let deep=nums extend { temp raw=triple(deep.value) fee=triple(deep.raw) }
"#,
    )
    .unwrap();
    publish(&upstream);
    mount(&consumer, &upstream);
    let root = consumer.project.path();
    fs::write(root.join("ops.py"), "def join(a:int,b:int,c:int)->str:\n    return f'{a} {b} {c}'\n").unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
from "ops.py" import join
let joined=join(d.big.n,d.more.fee,d.nums.value)
let kept=[...d.deep pick { fee as value }]
"#,
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    assert_eq!(values(&consumer, "joined"), json!(["2 6 2", "4 12 4"]));
    assert_eq!(values(&consumer, "kept"), json!([9, 18, 27, 36]));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}
