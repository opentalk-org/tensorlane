//! An upstream snapshot is required only for the selected source occurrences.
//! The anonymous graph intentionally shares equal values across projects.
use super::*;

pub(super) const URL: &str = "https://github.com/example/shared";

#[tokio::test]
async fn local_dependency_owners_share_only_selected_immutable_revisions() -> Result<()> {
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join(FILE), "let samples=[73,11,73]\n").unwrap();
    fs::write(dir.join("tl.toml"), "[project]\nbranch='release-artifacts'\n").unwrap();
    git(&upstream, &["add", "."]);
    git(
        &upstream,
        &["-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-m", "upstream"],
    );
    let run = preview(upstream.cli().args(["run", TABLE]));
    upstream.connect().await?;
    let root = consumer.project.path();
    let pin = format!("[deps.shared]\ngit='{URL}'\nrev='published'\n");
    fs::write(root.join("tl.toml"), format!("{pin}store=true\n")).unwrap();
    fs::write(root.join("tl.lock"), format!("{pin}sha='{}'\n", "a".repeat(40))).unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@shared/pipeline.tlane" as d
let rows=d.samples
let selected=sql`SELECT value FROM ${rows} WHERE value>20`
let standalone=[42]
"#,
    )
    .unwrap();
    let config = root.join("tl.local.toml");
    fs::write(&config, format!("[deps.override]\nshared={{path={:?},store={:?}}}", dir, upstream.root))
        .unwrap();
    let target = "pipeline.tlane:selected";
    assert!(reject(consumer.cli().args(["--locked", "plan", target])).contains("--locked"));
    let first = plan(&consumer, &[target]);
    let origin = first["nodes"].as_array().unwrap().iter().find_map(|n| n.get("origin")).unwrap();
    assert_eq!(origin["commit"], run["commit"]);
    let out = preview(consumer.cli().args(["run", target, "--plan", first["plan_hash"].as_str().unwrap()]));
    assert_eq!(out["status"], "succeeded");
    assert_eq!(preview(consumer.cli().args(["run", target]))["leases"], 0);
    fs::write(dir.join(FILE), "let samples=[1]\n").unwrap();
    assert!(plan(&consumer, &["pipeline.tlane:standalone"])["plan_hash"].is_string());
    assert!(reject(consumer.cli().args(["plan", target])).contains("clean upstream"));
    fs::remove_file(config).unwrap();
    let sha = String::from_utf8(git(&upstream, &["rev-parse", "HEAD"])).unwrap();
    git(&consumer, &["fetch", "--no-tags", dir.to_str().unwrap(), sha.trim()]);
    fs::write(root.join("tl.lock"), format!("{pin}sha='{}'\n", sha.trim())).unwrap();
    assert!(reject(consumer.cli().args(["--locked", "plan", target])).contains("missing required snapshot"));
    upstream.terminate().await;
    drop(upstream);
    consumer.connect().await?;
    consumer.signal("-KILL");
    consumer.connect().await?;
    let rows = preview(consumer.cli().args(["sql", r#"SELECT value FROM "pipeline.tlane:selected""#]));
    assert_eq!(rows, json!([{"value":73},{"value":73}]));
    assert_eq!(preview(consumer.cli().args(["diff", "main..main"])), json!([]));
    consumer.terminate().await;
    Ok(())
}

/// Commit the sources of an upstream checkout and run them.
pub(super) fn save(upstream: &Host) {
    git(upstream, &["add", "."]);
    let identity = ["-c", "user.name=test", "-c", "user.email=test@example.org"];
    git(upstream, &[&identity[..], &["commit", "-m", "upstream"]].concat());
}

pub(super) fn publish(upstream: &Host) {
    save(upstream);
    assert_eq!(preview(upstream.cli().args(["run", FILE]))["status"], "succeeded");
}

/// Read the store of a local upstream checkout as `@shared`.
pub(super) fn mount(consumer: &Host, upstream: &Host) {
    let root = consumer.project.path();
    let pin = format!("[deps.shared]\ngit='{URL}'\nrev='published'\n");
    fs::write(root.join("tl.toml"), format!("{pin}store=true\n")).unwrap();
    fs::write(root.join("tl.lock"), format!("{pin}sha='{}'\n", "a".repeat(40))).unwrap();
    let config =
        format!("[deps.override]\nshared={{path={:?},store={:?}}}", upstream.project.path(), upstream.root);
    fs::write(root.join("tl.local.toml"), config).unwrap();
}

#[tokio::test]
async fn a_dependency_shares_tables_with_hidden_rows() -> Result<()> {
    // Regression: a filtered table has no predictable copy, so the run was
    // refused instead of downloading it.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    let some = "let some=sql`SELECT value FROM ${samples} WHERE value>1`";
    fs::write(dir.join(FILE), format!("let samples=[1,2,3]\n{some}\n")).unwrap();
    publish(&upstream);
    upstream.connect().await?;
    let root = consumer.project.path();
    mount(&consumer, &upstream);
    fs::write(root.join("ops.py"), "def double(n:int)->int:\n    return n*2\n").unwrap();
    fs::write(
        root.join(FILE),
        "import \"@shared/pipeline.tlane\" as d\nfrom \"ops.py\" import double\nlet few=double(d.some.value)\nlet all=double(d.samples.value)\n",
    )
    .unwrap();
    // A plan downloads nothing.
    assert!(reject(consumer.cli().args(["plan", FILE])).contains("run or pull @shared first"));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    for (table, expected) in [("few", json!([4, 6])), ("all", json!([2, 4, 6]))] {
        let query = format!("SELECT value FROM \"{FILE}:{table}\" ORDER BY _pos");
        let rows = preview(consumer.cli().args(["sql", &query]));
        let values = rows.as_array().unwrap().iter().map(|r| r["value"].clone()).collect::<Vec<_>>();
        assert_eq!(json!(values), expected);
    }
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    assert!(plan(&consumer, &[FILE])["plan_hash"].is_string());
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_dependency_keeps_large_byte_values() -> Result<()> {
    // Regression: the copy bound `bytes` as inline values and refused the
    // descriptors of larger ones, also for readers of another table.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(dir.join("ops.py"), "def make(n:int)->bytes:\n    return b'x'*n\n").unwrap();
    fs::write(
        dir.join(FILE),
        "from \"ops.py\" import make\nlet samples=[10,65537]\nlet data=make(samples.value)\nlet wide=samples extend { one=make(samples.value) }\n",
    )
    .unwrap();
    publish(&upstream);
    upstream.connect().await?;
    let root = consumer.project.path();
    mount(&consumer, &upstream);
    fs::write(root.join("ops.py"), "def size(a:bytes,b:bytes)->int:\n    return len(a)+len(b)\n").unwrap();
    fs::write(
        root.join(FILE),
        "import \"@shared/pipeline.tlane\" as d\nfrom \"ops.py\" import size\nlet w=d.wide\nlet both=size(w.one,d.data.value)\nlet plain=d.samples\nlet data=d.data\n",
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    let rows =
        preview(consumer.cli().args(["sql", r#"SELECT value FROM "pipeline.tlane:both" ORDER BY _pos"#]));
    assert_eq!(rows, json!([{"value":20},{"value":131_074}]));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

#[tokio::test]
async fn a_dependency_shares_derived_and_picked_columns() -> Result<()> {
    // Regression: the consumer ran `draw` again, or failed.
    let mut upstream = starter();
    let mut consumer = starter();
    let dir = upstream.project.path().to_owned();
    fs::write(
        dir.join("ops.py"),
        "import random\ndef draw(n:int)->int:\n    return random.SystemRandom().getrandbits(40)\n",
    )
    .unwrap();
    fs::write(
        dir.join(FILE),
        "from \"ops.py\" import draw\nlet samples=[1,2,3]\nlet wide=samples extend { one=draw(wide.value) }\nlet more=draw(samples.value) extend { two=draw(more.value) }\nlet renamed=draw(samples.value) pick { value as v }\n",
    )
    .unwrap();
    publish(&upstream);
    let root = consumer.project.path();
    mount(&consumer, &upstream);
    fs::write(root.join("ops.py"), "def add(a:int,b:int)->int:\n    return a+b\n").unwrap();
    fs::write(
        root.join(FILE),
        "import \"@shared/pipeline.tlane\" as d\nfrom \"ops.py\" import add\nlet wide=[...d.wide]\nlet more=[...d.more]\nlet renamed=[...d.renamed]\nlet sums=add(d.wide.value,d.wide.one)\n",
    )
    .unwrap();
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["status"], "succeeded");
    let read = |host: &Host, query: String| preview(host.cli().args(["sql", &query]));
    for (table, columns) in [("wide", "value, one"), ("more", "value, two"), ("renamed", "v")] {
        let query = format!("SELECT {columns} FROM \"{FILE}:{table}\" ORDER BY _pos");
        assert_eq!(read(&consumer, query.clone()), read(&upstream, query), "{table}");
    }
    let sums = read(&consumer, format!("SELECT value FROM \"{FILE}:sums\" ORDER BY _pos"));
    let query = format!("SELECT value + one AS value FROM \"{FILE}:wide\" ORDER BY _pos");
    assert_eq!(sums, read(&upstream, query));
    assert_eq!(preview(consumer.cli().args(["run", FILE]))["leases"], 0);
    upstream.connect().await?;
    upstream.terminate().await;
    consumer.connect().await?;
    consumer.terminate().await;
    Ok(())
}

fn revision(host: &Host) -> String {
    let file = host.project.path().join("input.tlane");
    fs::write(&file, "let rows=[7]\n").unwrap();
    git(host, &["add", "input.tlane"]);
    let tree = String::from_utf8(git(host, &["write-tree"])).unwrap();
    let sha = git(
        host,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.org",
            "commit-tree",
            tree.trim(),
            "-m",
            "shared input",
        ],
    );
    fs::remove_file(file).unwrap();
    String::from_utf8(sha).unwrap().trim().into()
}

#[tokio::test]
async fn aliases_with_one_git_revision_and_equal_rows_do_not_share_store_policy() -> Result<()> {
    let mut host = starter();
    let sha = revision(&host);
    let root = host.project.path().to_owned();
    let index = fs::read(root.join(".git/index")).unwrap();
    let refs = git(&host, &["for-each-ref"]);
    let pin = format!("git='{URL}'\nrev='v1'\nsha='{sha}'\n");
    fs::write(root.join("tl.lock"), format!("[deps.a]\n{pin}[deps.b]\n{pin}")).unwrap();
    fs::write(root.join("ops.py"), "def add(a:int,b:int)->int:\n    return a+b\n").unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@a/input.tlane" as a
import "@b/input.tlane" as b
from "ops.py" import add
fn swap(x,y) { return (y,x) }
fn first(x,y) { return x }
let localRows=[7]
let driver=[1,2]
let (right,left)=swap(a.rows,b.rows)
let onlyLeft=first(left,right)
let both=[...left,...right]
let cols=driver extend {
    closed=add(driver.value,left.value)
    opened=add(driver.value,right.value)
    own=add(driver.value,localRows.value)
}
let alias=cols
let localCount=sql`SELECT count(*) AS n FROM ${alias}`
let filterLeft=sql`SELECT own AS n FROM ${alias} WHERE closed>0`
let readRight=sql`SELECT opened AS n FROM ${alias}`
let fromLeft=loop(max_iters=1) { let t=add(driver.value,left.value) return t }
"#,
    )
    .unwrap();
    host.connect().await?;
    let mut original = None;
    for required in ["", "a", "b", ""] {
        let mut cfg = "[deps]\n".to_owned();
        for alias in ["a", "b"] {
            let mode = if alias == required { "true" } else { "'fallback'" };
            cfg.push_str(&format!("{alias}={{git='{URL}',rev='v1',store={mode}}}\n"));
        }
        fs::write(root.join("tl.toml"), cfg).unwrap();
        for (origins, names) in [
            ("", &["localRows", "localCount", "cols.value", "alias.own"][..]),
            ("a", &["onlyLeft", "left", "filterLeft", "alias.closed", "fromLeft"]),
            ("b", &["right", "readRight", "cols.opened"]),
            ("ab", &["both", "alias", "left right", "right left"]),
        ] {
            for name in names {
                let mut cmd = host.cli();
                cmd.args(["--locked", "plan", FILE]).args(name.split_whitespace());
                if !required.is_empty() && origins.contains(required) {
                    let err = reject(&mut cmd);
                    assert_eq!(
                        err,
                        format!("VersionGone: missing required snapshot for @{required}"),
                        "{name}"
                    );
                } else {
                    let result = preview(&mut cmd);
                    if *name == "localRows" {
                        assert_eq!(&result, original.get_or_insert_with(|| result.clone()));
                    }
                    assert!(!result["stages"].as_array().unwrap().is_empty(), "{name}");
                }
            }
        }
    }
    assert_eq!(git(&host, &["for-each-ref"]), refs);
    assert_eq!(fs::read(root.join(".git/index")).unwrap(), index);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn cache_predicates_check_the_columns_the_filter_reads() -> Result<()> {
    let mut host = starter();
    let sha = revision(&host);
    let root = host.project.path().to_owned();
    let deps = format!("[deps.d]\ngit='{URL}'\nrev='v1'\n");
    fs::write(root.join("tl.lock"), format!("{deps}sha='{sha}'\n")).unwrap();
    fs::write(root.join("ops.py"), "def add(a:int,b:int)->int:\n    return a+b\n").unwrap();
    fs::write(
        root.join(FILE),
        r#"
import "@d/input.tlane" as d
from "ops.py" import add
let own=[7]
let driver=[1,2]
let mixed=driver extend {
    closed=add(driver.value,d.rows.value)
    opened=add(driver.value,own.value)
    temp hidden=add(driver.value,2)
}
"#,
    )
    .unwrap();
    host.connect().await?;
    for required in [true, false] {
        fs::write(root.join("tl.toml"), format!("{deps}store={required}\n")).unwrap();
        for action in ["REFRESH", "UNREFRESH"] {
            for (expr, needs_store) in [
                ("opened>0 AND _pos=1", false),
                ("'closed'='opened'", false),
                ("ABS(closed)>0", true),
                (r#""pipeline.tlane:mixed".closed>1"#, true),
                ("opened IN (SELECT 1 WHERE closed>0)", true),
                ("EXISTS (SELECT 1 FROM (VALUES (7)) AS local(closed) WHERE closed>0)", false),
                ("hidden>0", false),
            ] {
                let mut cmd = host.cli();
                let rule = format!("{action} {FILE}:mixed.opened WHERE {expr}");
                cmd.args(["--locked", "plan", FILE, "mixed.opened", "--cache", &rule]);
                if expr == "hidden>0" {
                    assert!(reject(&mut cmd).contains("hidden"), "{expr}");
                } else if required && needs_store {
                    assert_eq!(reject(&mut cmd), "VersionGone: missing required snapshot for @d");
                } else {
                    assert!(!preview(&mut cmd)["stages"].as_array().unwrap().is_empty(), "{expr}");
                }
            }
        }
    }
    host.terminate().await;
    Ok(())
}
