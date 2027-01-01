//! What the Workbench says about the space of a project.
use serde_json::{Value, json};

use crate::desk::{Desk, python};
use crate::soon;

const OPS: &str = "from typing import Iterator
def double(x: int) -> int: return x * 2
def inc(x: int) -> int: return x + 1
def total(items: Iterator[int]) -> int: return sum(items)
";
const FLOW: &str = "from \"ops.py\" import double, inc, total
let start = [5]
let last = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return current
}
let after = inc(double(last.value))
";

fn entry<'a>(entries: &'a Value, label: &str) -> &'a Value {
    let mut found = entries.as_array().unwrap().iter().filter(|entry| entry["label"] == label);
    found.next().unwrap_or_else(|| panic!("no {label} in {entries}"))
}

fn sum(entries: &Value) -> u64 {
    entries.as_array().unwrap().iter().map(|entry| entry["bytes"].as_u64().unwrap()).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_is_told_by_the_code_behind_it() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write("ops.py", OPS);
    desk.write("a.tlane", FLOW);
    desk.tl("check --codegen --update-lock").ok();
    desk.run("a.tlane:after");
    let window = desk.serve(desk.command("--json ui --port 0"));
    let url = window.said["url"].as_str().unwrap();
    let asked = reqwest::Client::new().post(format!("{url}v1/work/Storage"));
    let asked = asked.body(json!({ "Usage": { "branch": "main" } }).to_string()).send();
    let said = soon("the answer", asked).await.unwrap().text().await.unwrap();
    let usage: Value = serde_json::from_str(said.lines().next().unwrap()).unwrap();
    let (usage, other) = (&usage["Storage"], &usage["Storage"]["other"]);

    let tables = usage["tables"].as_array().unwrap();
    let size = |table: &Value| (table["bytes"].as_u64().unwrap(), table["shared_bytes"].as_u64().unwrap());
    assert!(tables.is_sorted_by(|a, b| size(a) >= size(b)), "the largest first: {usage}");
    let after = tables.iter().find(|table| table["name"] == "a.tlane:after");
    assert!(entry(&after.unwrap()["intermediates"], "double")["bytes"].as_u64().unwrap() > 0, "{usage}");
    let looped = entry(&other["loops"], "Loop (last)");
    for name in ["state", "current", "next_val"] {
        assert!(entry(&looped["items"], name)["count"].as_u64().unwrap() > 1, "{looped}");
    }
    assert_eq!(other["intermediates"], json!([]), "all code is there: {other}");
    let cached = other["unit_cache_ops"].as_array().unwrap();
    assert!(
        !cached.is_empty()
            && cached.iter().all(|op| op["label"] != "Untagged cache" && op["label"] != "Other operations"),
        "{other}"
    );
    entry(&other["unit_cache_ops"], "double");

    assert_eq!(sum(&looped["items"]), looped["bytes"].as_u64().unwrap());
    assert_eq!(other["intermediates_bytes"], sum(&other["loops"]) + sum(&other["intermediates"]));
    assert_eq!(other["unit_cache_bytes"], sum(&other["unit_cache_ops"]));
    let rest = ["intermediates", "unit_cache", "metadata", "telemetry", "unused", "git", "overhead"];
    let rest = rest.map(|part| other[format!("{part}_bytes")].as_u64().unwrap()).iter().sum::<u64>();
    assert_eq!(usage["other_bytes"], rest);
    assert_eq!(usage["stored"], sum(&usage["tables"]) + rest);
    assert_eq!(window.stop(), Some(0));
}
