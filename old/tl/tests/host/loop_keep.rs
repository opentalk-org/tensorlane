//! KEEP of an operation inside a loop body (docs/runtime.md, "Cache programs";
//! docs/requirements.md, "Identity and planning"): an equivalent edit maps onto
//! the base lineage, so the loop and its consumers stay cached, and the
//! persisted mapping keeps later runs cached without `--cache`.
use super::*;

const FLOW: &str = "from \"ops.py\" import spread, double\n\
    let input = [1, 2, 3]\n\
    let looped = loop(max_iters = 2) {\n  let t = spread(input.value group all)\n  return t\n}\n\
    let after = double(looped.value)\n";

/// An N->M call over a whole group, like `generate_rollouts(... cogroup all)`.
const SPREAD: &str =
    "def spread(xs: Iterator[int]) -> Iterator[int]:\n    for x in xs:\n        yield x + 1\n";

/// Same outputs as SPREAD, with a hoisted constant as in the reported edit.
const SPREAD_HOISTED: &str = "def spread(xs: Iterator[int]) -> Iterator[int]:\n    step = 1\n    for x in xs:\n        yield x + step\n";

const DOUBLE: &str = "def double(x: int) -> int:\n    return 2 * x\n";

fn sources(host: &Host, spread: &str) {
    let root = host.project.path();
    fs::write(root.join("ops.py"), format!("from typing import Iterator\n{spread}{DOUBLE}")).unwrap();
    fs::write(root.join("flow.tlane"), FLOW).unwrap();
    output(host.cli().args(["check", "--update-lock", "--codegen"]));
}

fn run(host: &Host, cache: Option<&str>) -> Value {
    let mut cmd = host.cli();
    cmd.args(["run", "flow.tlane:after"]);
    if let Some(cache) = cache {
        cmd.args(["--cache", cache]);
    }
    let run = preview(&mut cmd);
    assert_eq!(run["status"], "succeeded", "{cache:?}: {run}");
    run
}

fn stages(host: &Host, cache: Option<&str>) -> usize {
    let mut args = vec!["flow.tlane:after"];
    if let Some(cache) = cache {
        args.extend(["--cache", cache]);
    }
    plan(host, &args)["stages"].as_array().unwrap().len()
}

fn values(host: &Host) -> Vec<i64> {
    let rows = preview(host.cli().args(["sql", r#"SELECT value FROM "flow.tlane:after" ORDER BY _pos"#]));
    rows.as_array().unwrap().iter().map(|r| r["value"].as_i64().unwrap()).collect()
}

#[tokio::test]
async fn equivalent_inner_edit_under_keep_leaves_the_loop_and_consumers_cached() -> Result<()> {
    let mut host = starter();
    sources(&host, SPREAD);
    assert!(run(&host, None)["leases"].as_u64().unwrap() > 0);
    let original = values(&host);
    assert_eq!(original, vec![4, 6, 8]);

    sources(&host, SPREAD_HOISTED);
    assert!(stages(&host, None) > 0, "an inner code change must invalidate the loop");
    let keep = "KEEP ops.py:spread";
    assert_eq!(stages(&host, Some(keep)), 0, "KEEP must map the loop and its consumer to the base");
    assert_eq!(run(&host, Some(keep))["leases"], 0);
    assert_eq!(values(&host), original);
    // The mapping persisted with the commit: no `--cache` needed any more.
    assert_eq!(stages(&host, None), 0);
    assert_eq!(run(&host, None)["leases"], 0);
    assert_eq!(values(&host), original);

    // UNKEEP of the inner op restores recomputation with the edited code.
    assert!(stages(&host, Some("UNKEEP ops.py:spread")) > 0);
    // The loop itself is never a KEEP target.
    reject(host.cli().args(["plan", "flow.tlane:after", "--cache", "KEEP flow.tlane:looped"]));
    host.connect().await?;
    host.terminate().await;
    Ok(())
}
