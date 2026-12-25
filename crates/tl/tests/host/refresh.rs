//! Masked refresh of operations that are not row-aligned maps
//! (docs/runtime.md, "Cache programs"): a reduction selects its whole group,
//! a stale starting view executes every parent, and shapes that record no
//! row-to-parent mapping are rejected while planning.
use super::*;

fn values(host: &Host, table: &str) -> Vec<i64> {
    let sql = format!(r#"SELECT value FROM "{table}" ORDER BY _pos"#);
    let rows = preview(host.cli().args(["sql", &sql]));
    rows.as_array().unwrap().iter().map(|r| r["value"].as_i64().unwrap()).collect()
}

fn run(host: &Host, target: &str, cache: &str) -> Value {
    let mut cmd = host.cli();
    cmd.args(["run", target]);
    if !cache.is_empty() {
        cmd.args(["--cache", cache]);
    }
    let run = preview(&mut cmd);
    assert_eq!(run["status"], "succeeded", "{cache}: {run}");
    run
}

fn sources(host: &Host, python: &str, flow: &str) {
    let root = host.project.path();
    fs::write(root.join("ops.py"), format!("from typing import Iterator\n{python}")).unwrap();
    fs::write(root.join("flow.tlane"), flow).unwrap();
    output(host.cli().args(["check", "--update-lock", "--codegen"]));
}

const REDUCE: &str =
    "from \"ops.py\" import total\nlet input = [1, 2, 3]\nlet out = total(input.value group all)\n";

fn total(offset: i64) -> String {
    format!("def total(xs: Iterator[int]) -> int:\n    return sum(xs) + {offset}\n")
}

/// Every execution returns a new value, so values reveal which runs
/// executed the group. KEEP rejects reductions, so the code never changes.
const STAMPED: &str = "import time\n\
    def total(xs: Iterator[int]) -> int:\n    return sum(xs) + time.time_ns() // 1000 * 1000\n";

#[tokio::test]
async fn predicate_refresh_of_a_global_reduction_selects_its_whole_group() -> Result<()> {
    let mut host = starter();
    sources(&host, STAMPED, REDUCE);
    let out = "flow.tlane:out";
    let value = |cache: &str| {
        run(&host, out, cache);
        let values = values(&host, out);
        assert_eq!(values.len(), 1, "{cache}");
        values[0]
    };
    let original = value("");
    assert_eq!(original % 1000, 6);
    assert_eq!(value("REFRESH flow.tlane:out WHERE value < 0"), original);
    let first = value(&format!("REFRESH flow.tlane:out WHERE value = {original}"));
    assert_ne!(first, original);
    assert_eq!(value(&format!("UNREFRESH flow.tlane:out WHERE value = {first}")), original);
    let second = value("REFRESH flow.tlane:out WHERE _pos = 0");
    assert!(![original, first].contains(&second));
    // A stacked refresh keeps the first original for a later undo.
    let stacked = value(&format!("REFRESH flow.tlane:out WHERE value = {second}"));
    assert!(![original, second].contains(&stacked));
    assert_eq!(value("UNREFRESH flow.tlane:out WHERE value > 0"), original);
    // The last matching statement wins for the group.
    let both = "REFRESH flow.tlane:out WHERE value > 0; UNREFRESH flow.tlane:out WHERE value > 0";
    assert_eq!(value(both), original);
    let whole = value("REFRESH flow.tlane:out");
    assert_ne!(whole, original);
    let again = value(&format!("REFRESH flow.tlane:out WHERE value = {whole}"));
    assert_ne!(again, whole);
    // New input rows invalidate the starting view. Its overridden original
    // belongs to other inputs, so even an undo recomputes the whole group.
    sources(&host, STAMPED, &REDUCE.replace("[1, 2, 3]", "[1, 2, 4]"));
    let recomputed = value("UNREFRESH flow.tlane:out WHERE value > 0");
    assert!(recomputed % 1000 == 7 && ![original, again].contains(&recomputed));
    assert_eq!(value("REFRESH flow.tlane:out WHERE value < 0"), recomputed);
    host.connect().await?;
    host.terminate().await;
    Ok(())
}

const STALE: &str = r#"from "ops.py" import rep, inc, total
let input = [1, 2, 3]
let reps = rep(input.value)
let out = total(reps.value group all)
let mapped = inc(reps.value)
"#;

fn staged(copies: usize) -> String {
    format!(
        "def rep(x: int) -> list[int]:\n    return [x] * {copies}\n\
         def inc(x: int) -> int:\n    return x + 1\n{}",
        total(0)
    )
}

#[tokio::test]
async fn predicate_refresh_with_a_changed_upstream_executes_every_parent() -> Result<()> {
    let mut host = starter();
    sources(&host, &staged(1), STALE);
    run(&host, "flow.tlane:out", "");
    run(&host, "flow.tlane:mapped", "");
    assert_eq!(values(&host, "flow.tlane:mapped"), [2, 3, 4]);
    // The expansion reruns in the same run, so both consumers are released
    // only after their snapshots are known.
    sources(&host, &staged(2), STALE);
    run(&host, "flow.tlane:out", "REFRESH flow.tlane:out WHERE value > 1000");
    assert_eq!(values(&host, "flow.tlane:out"), [12]);
    sources(&host, &staged(3), STALE);
    run(&host, "flow.tlane:mapped", "REFRESH flow.tlane:mapped WHERE _pos = 0");
    assert_eq!(values(&host, "flow.tlane:mapped"), [2, 2, 2, 3, 3, 3, 4, 4, 4]);
    // The expansion is already sealed: planning sees the changed snapshot.
    run(&host, "flow.tlane:out", "REFRESH flow.tlane:out WHERE value > 1000");
    assert_eq!(values(&host, "flow.tlane:out"), [18]);
    host.connect().await?;
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn predicate_refresh_without_a_parent_mapping_is_rejected_while_planning() -> Result<()> {
    let mut host = starter();
    let python =
        format!("{}def keep_all(xs: Iterator[int]) -> Iterator[int]:\n    yield from xs\n", total(0));
    let flow = format!(
        "from \"ops.py\" import keep_all\n{REDUCE}let pairs = [{{k: 1, v: 2}}, {{k: 1, v: 3}}]\n\
         let keyed = total(pairs.v group by pairs.k)\n\
         let dedup = keep_all(pairs.v group by pairs.k)\n\
         let picked = sql`SELECT value FROM ${{input}}`\n\
         let looped = loop(max_iters = 1) {{ let t = total(input.value group all) return t }}\n"
    );
    sources(&host, &python, &flow);
    for (table, producer) in [
        ("keyed", "a reduction over keyed, windowed or ranked groups (`group by`, `cogroup by`)"),
        ("dedup", "a grouped many-to-many call, such as a per-key dedup"),
        ("picked", "a SQL query"),
        ("looped", "a loop"),
    ] {
        let target = format!("flow.tlane:{table}");
        for verb in ["REFRESH", "UNREFRESH"] {
            let cache = format!("{verb} {target} WHERE _pos = 0");
            let error = reject(host.cli().args(["plan", &target, "--cache", &cache]));
            let expected = format!(
                "cannot slice {target} with WHERE: it is produced by {producer}; \
                 {verb} the whole table instead ({verb} {target})"
            );
            assert_eq!(error, expected);
        }
        plan(&host, &[&target, "--cache", &format!("REFRESH {target}")]);
    }
    host.connect().await?;
    host.terminate().await;
    Ok(())
}

fn head(host: &Host, branch: &str) -> Vec<String> {
    let log = preview(host.cli().args(["log", "-n", "2", "--branch", branch]));
    log.as_array().unwrap().iter().map(|e| e["commit"].as_str().unwrap().to_owned()).collect()
}

fn try_run(host: &Host, rows: &str) -> Value {
    let run = preview(host.cli().args(["run", "flow.tlane:out", "--try", rows]));
    assert_eq!((&run["status"], &run["branch"]), (&json!("succeeded"), &json!("try/main")), "{run}");
    // Only the refreshed rows execute the changed code.
    assert_eq!(run["completed_rows"].to_string(), rows, "{run}");
    run
}

const INC: &str = "from \"ops.py\" import inc, total\nlet input = [1, 2, 3, 4]\n\
    let out = inc(input.value)\nlet sum = total(input.value group all)\n";

fn inc(offset: i64) -> String {
    format!("def inc(x: int) -> int:\n    return x + {offset}\n{}", total(0))
}

/// `tl run --try N` (docs/cli.md, "Try new code on a few rows"): the first N
/// rows run the checkout's code on a fresh `try/<branch>` seeded by the
/// branch head, a rerun replaces it, and the branch itself never moves.
#[tokio::test]
async fn try_recomputes_a_prefix_into_a_replaced_branch_seeded_by_the_head() -> Result<()> {
    let mut host = starter();
    sources(&host, &inc(1), INC);
    run(&host, "flow.tlane:out", "");
    let main = head(&host, "main");
    assert_eq!(values(&host, "flow.tlane:out"), [2, 3, 4, 5]);
    sources(&host, &inc(100), INC);
    let tried = |rows: &str| {
        let run = try_run(&host, rows);
        let commits = head(&host, "try/main");
        assert_eq!((commits[0].as_str(), &commits[1]), (run["commit"].as_str().unwrap(), &main[0]));
        let sql = r#"SELECT value FROM "try/main"."flow.tlane:out" ORDER BY _pos"#;
        let rows = preview(host.cli().args(["sql", sql]));
        let values: Vec<i64> =
            rows.as_array().unwrap().iter().map(|r| r["value"].as_i64().unwrap()).collect();
        (commits[0].clone(), values)
    };
    let (first, values_first) = tried("2");
    assert_eq!(values_first, [101, 102, 4, 5]);
    // A rerun replaces the try: its parent is the head again, not the first try.
    let (second, values_second) = tried("3");
    assert_ne!(second, first);
    assert_eq!(values_second, [101, 102, 103, 5]);
    assert_eq!(head(&host, "main"), main);
    assert_eq!(values(&host, "flow.tlane:out"), [2, 3, 4, 5]);
    let zero = host.cli().args(["run", "flow.tlane:out", "--try", "0"]).output().unwrap();
    assert!(!zero.status.success() && String::from_utf8_lossy(&zero.stderr).contains("--try"), "{zero:?}");
    // A try only ever replaces a try/ branch, never one named for something else.
    preview(host.cli().args(["run", "flow.tlane:out", "--branch", "exp", "--from", "main"]));
    let exp = head(&host, "exp");
    for branch in ["main", "exp"] {
        let error = reject(host.cli().args(["run", "flow.tlane:out", "--try", "2", "--branch", branch]));
        assert_eq!(error, format!("--try publishes to a try/ branch other than main, not {branch}"));
    }
    assert_eq!((head(&host, "main"), head(&host, "exp")), (main.clone(), exp));
    // A try rejected while planning keeps the previous try.
    let error = reject(host.cli().args(["run", "flow.tlane:sum", "--try", "2"]));
    assert_eq!(error, "KEEP requires a compatible compute op: flow.tlane:sum");
    assert_eq!(head(&host, "try/main")[0], second);
    assert_eq!(head(&host, "main"), main);
    host.connect().await?;
    host.terminate().await;
    Ok(())
}
