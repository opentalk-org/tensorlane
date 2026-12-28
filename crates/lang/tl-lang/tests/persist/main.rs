mod durability;
#[path = "../fixtures/mod.rs"]
mod fixtures;

use fixtures::no_sql;
use tl_core::{Map, Result};
use tl_graph::{Compilation, Field, OpKind, PersistMode, Schema, TypeSpec};
use tl_lang::{Frontend, Severity, check_sample, generate};
use tl_source::InMemoryVfs;
use tl_syntax::format;

const OPS: &str = r#"
from ops._types import A, B, Event, Scores
def inc(x: int) -> int: return x + 1
def pair(x: int) -> tuple[int, int]: return x, x + 1
def route(x: int) -> Event: return A(x) if x > 0 else B(x)
def add(x: int, y: int) -> int: return x + y
def read(x: int, s: Scores) -> int: return x + s.score
def mark(x: int) -> bool: return x > 0
def store(x: int) -> int: return x
def disk(x: int) -> int: return x
"#;

pub(crate) fn repo(src: &str) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("funcs.py", OPS);
    fs.add(
        "main.tlane",
        format!(
            "type A {{ x: int }}\n\
             type B {{ y: int }}\n\
             type Event = A | B\n\
             type Scores {{ score: int }}\n\
             from \"funcs.py\" import inc, pair, route, add, read, mark\n\
             {src}"
        ),
    );
    for (name, data) in generate(&fs).unwrap() {
        fs.add(&name, data);
    }
    fs
}

fn sql_ok(_: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    Ok(inputs.values().next().cloned().unwrap_or_else(|| vec![Field::new("v", TypeSpec::Int)]))
}

pub(crate) fn compile(src: &str) -> Result<Compilation> {
    Frontend::new(sql_ok).compile(&repo(src))
}

pub(crate) fn node<'a>(c: &'a Compilation, name: &str) -> &'a tl_graph::OpNode {
    &c.graph.nodes[&c.names.tables[&format!("main.tlane:{name}")].row.node]
}

fn col_node<'a>(c: &'a Compilation, table: &str, col: &str) -> &'a tl_graph::OpNode {
    &c.graph.nodes[&c.names.tables[&format!("main.tlane:{table}")].columns[col].node]
}

#[test]
fn prefixes_destructuring_extend_and_formatter_roundtrip() -> Result<()> {
    let raw = r#"
external base: { id: int }
external loop_in: { id: int }
temp let t = inc(base.id)
store let s = inc(base.id)
disk let d = inc(base.id)
temp let (ta, tb) = pair(base.id)
store let (sa, sb) = pair(base.id)
disk let (da, db) = pair(base.id)
store let (ea: A, eb: B) = route(base.id)
disk let (fa: A, fb: B) = route(base.id)
let ext = base extend {
  plain = inc(base.id)
  temp tc = inc(base.id)
  store sc = inc(base.id)
  disk dc = inc(base.id)
  store (sp1, sp2) = pair(base.id)
  disk (dp1, dp2) = pair(base.id)
}
fn wrap(x) {
  store let inner = inc(x)
  disk let cached = inc(inner)
  return cached
}
let wrapped = wrap(base.id)
let looped = loop(max_iters = 2) {
  store let step = inc(loop_in.id)
  disk let saved = inc(step)
  return saved
}
"#;
    let formatted = format(raw)?;
    assert_eq!(format(&formatted)?, formatted);
    for expected in [
        "temp let t = inc(base.id)",
        "store let s = inc(base.id)",
        "disk let d = inc(base.id)",
        "store let (sa, sb) = pair(base.id)",
        "disk let (da, db) = pair(base.id)",
        "  temp tc = inc(base.id)",
        "  store sc = inc(base.id)",
        "  disk dc = inc(base.id)",
        "  store (sp1, sp2) = pair(base.id)",
        "  disk (dp1, dp2) = pair(base.id)",
    ] {
        assert!(formatted.contains(expected), "missing `{expected}` in:\n{formatted}");
    }

    let c = compile(&formatted)?;
    assert_eq!(node(&c, "base").persist, PersistMode::Stored);
    assert_eq!(node(&c, "base").hints.get("persist").map(String::as_str), Some("store"));
    assert_eq!(node(&c, "wrapped").persist, PersistMode::Disk);
    assert_eq!(node(&c, "wrapped").hints.get("persist").map(String::as_str), Some("disk"));
    assert_eq!(node(&c, "looped").persist, PersistMode::Auto);
    assert!(!node(&c, "looped").hints.contains_key("persist"));
    let OpKind::Loop { body, .. } = &node(&c, "looped").kind else { panic!("expected loop") };
    let persist_modes: Vec<_> = body.nodes.values().map(|n| n.persist).collect();
    assert!(persist_modes.contains(&PersistMode::Stored));
    assert!(persist_modes.contains(&PersistMode::Disk));

    // Distinct bindings for each tier on distinct inputs verify exact hints.
    let c2 = compile(
        r#"
        let a = [1]
        temp let b = [2]
        store let c = [3]
        disk let d = [4]
        let e = a extend {
          plain = inc(a.value)
          temp tc = inc(b.value)
          store sc = inc(c.value)
          disk dc = inc(d.value)
        }
    "#,
    )?;
    for (name, persist, hint) in [
        ("a", PersistMode::Auto, None),
        ("b", PersistMode::Ephemeral, None),
        ("c", PersistMode::Stored, Some("store")),
        ("d", PersistMode::Disk, Some("disk")),
    ] {
        assert_eq!(node(&c2, name).persist, persist);
        assert_eq!(node(&c2, name).hints.get("persist").map(String::as_str), hint);
    }
    for (col, persist, hint) in [
        ("plain", PersistMode::Auto, None),
        ("tc", PersistMode::Ephemeral, None),
        ("sc", PersistMode::Stored, Some("store")),
        ("dc", PersistMode::Disk, Some("disk")),
    ] {
        assert_eq!(col_node(&c2, "e", col).persist, persist);
        assert_eq!(col_node(&c2, "e", col).hints.get("persist").map(String::as_str), hint);
    }
    Ok(())
}

#[test]
fn contextual_store_and_disk_identifiers_remain_valid() -> Result<()> {
    let src = r#"
let x = [{ x: 1 }]
let store = x
let disk = x
let s_val = inc(store.x)
let d_val = inc(disk.x)
let call_s = store(x.x)
let call_d = disk(x.x)
let ext = x extend {
  store = inc(x.x)
  disk: int = inc(x.x)
  store total = inc(x.x)
  disk cached: int = inc(x.x)
  store (a, b) = pair(x.x)
  disk (c, d) = pair(x.x)
}
"#;
    let formatted = format(src)?;
    assert_eq!(format(&formatted)?, formatted);
    assert!(formatted.contains("store(x.x)"));
    assert!(formatted.contains("disk(x.x)"));
    assert!(formatted.contains("  store = inc(x.x)"));
    assert!(formatted.contains("  disk: int = inc(x.x)"));
    assert!(formatted.contains("  store (a, b) = pair(x.x)"));
    assert!(formatted.contains("  disk (c, d) = pair(x.x)"));

    let c = compile(
        r#"
        let x = [{ x: 1 }]
        let store = [{ v: 1 }]
        let disk = [{ v: 2 }]
        let a = inc(store.v)
        let b = inc(disk.v)
        let ext = x extend {
          store = inc(x.x)
          disk: int = inc(x.x)
          store total = inc(x.x)
          disk cached: int = inc(x.x)
        }
    "#,
    )?;
    assert_eq!(node(&c, "store").persist, PersistMode::Auto);
    assert_eq!(node(&c, "disk").persist, PersistMode::Auto);
    assert_eq!(col_node(&c, "ext", "store").persist, PersistMode::Disk);
    assert!(c.names.tables["main.tlane:ext"].columns.contains_key("store"));
    assert!(c.names.tables["main.tlane:ext"].columns.contains_key("disk"));
    assert!(c.names.tables["main.tlane:ext"].columns.contains_key("total"));
    assert!(c.names.tables["main.tlane:ext"].columns.contains_key("cached"));

    // Prefixed binding whose own name is `store` or `disk`.
    let c_same = compile("store let store = [1]\ndisk let disk = [2]")?;
    assert_eq!(node(&c_same, "store").persist, PersistMode::Stored);
    assert_eq!(node(&c_same, "disk").persist, PersistMode::Disk);

    for bad in [
        "temp store let x = [1]",
        "store temp let x = [1]",
        "store external x: { id: int }",
        "disk external x: { id: int }",
    ] {
        assert!(format(bad).is_err(), "accepted invalid syntax: {bad}");
    }
    Ok(())
}

#[test]
fn tune_persist_overrides_inline_both_ways_and_updates_source_map() -> Result<()> {
    let c = compile(
        r#"
        temp let a = [1]
        store let b = [2]
        disk let c = [3]
        let d = [4]
        let ext = d extend {
          temp promoted = inc(d.value)
          store demoted = inc(c.value)
        }
        tune a { persist = "store" }
        tune b { persist = "auto" }
        tune c { persist = "temp" }
        tune d { persist = "disk" }
        tune ext.promoted { persist = "disk" }
        tune ext.demoted { persist = "temp" }
    "#,
    )?;
    for (name, persist, hint, ephemeral) in [
        ("a", PersistMode::Stored, Some("store"), false),
        ("b", PersistMode::Auto, None, false),
        ("c", PersistMode::Ephemeral, None, true),
        ("d", PersistMode::Disk, Some("disk"), false),
    ] {
        assert_eq!(node(&c, name).persist, persist);
        assert_eq!(node(&c, name).hints.get("persist").map(String::as_str), hint);
        assert_eq!(c.names.tables[&format!("main.tlane:{name}")].ephemeral, ephemeral);
    }
    assert!(check_sample(&c, "main.tlane:a").is_ok());
    assert!(check_sample(&c, "main.tlane:c").is_err());
    assert_eq!(col_node(&c, "ext", "promoted").persist, PersistMode::Disk);
    assert_eq!(col_node(&c, "ext", "promoted").hints["persist"], "disk");
    assert!(!c.names.tables["main.tlane:ext"].temp.contains("promoted"));
    assert_eq!(col_node(&c, "ext", "demoted").persist, PersistMode::Ephemeral);
    assert!(!col_node(&c, "ext", "demoted").hints.contains_key("persist"));
    assert!(c.names.tables["main.tlane:ext"].temp.contains("demoted"));

    // Lint unused-temp reflects post-tune ephemerality.
    let report = Frontend::new(no_sql).check(&repo(
        r#"
        temp let kept = [1]
        let dropped = [2]
        tune kept { persist = "store" }
        tune dropped { persist = "temp" }
    "#,
    ))?;
    let unused: Vec<_> = report
        .diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Warning && d.code == "unused-temp")
        .map(|d| d.message.as_str())
        .collect();
    assert_eq!(unused, ["temporary binding dropped has no consumers"]);
    Ok(())
}
