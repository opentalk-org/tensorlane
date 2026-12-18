//! An upstream snapshot is required only for the selected source occurrences.
//! The anonymous graph intentionally shares equal values across projects.
use super::*;

const URL: &str = "https://github.com/example/shared";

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
