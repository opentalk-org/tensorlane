use super::{Frontend, InMemoryVfs, Result, no_sql};
use tl_core::Set;

fn project(program: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let deps = "[deps.input]\ngit='https://github.com/example/input'\nrev='v1'\n";
    repo.add("tl.toml", deps);
    repo.add("tl.lock", format!("{deps}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add("@input/source.tlane", "let rows=[7]");
    repo.add(
        "ops.py",
        r#"
def add(x:int,y:int)->int:
    return x+y
def split(x:int)->tuple[int,int]:
    return x, x+1
def total(xs:list[int])->int:
    return sum(xs)
"#,
    );
    repo.add(
        "main.tlane",
        format!(
            r#"
import "@input/source.tlane" as d
from "ops.py" import add,split,total
let localRows=[7]
let driver=[1,2]
let alias=d.rows
{program}
"#
        ),
    );
    repo
}

#[test]
fn same_lineage_keeps_the_mount_on_each_occurrence() -> Result<()> {
    let repo = project(
        r#"
fn choose(a,b) { return b }
let selected=choose(localRows,d.rows)
let ignored=choose(d.rows,localRows)
let pairs=driver extend {
    closed=add(driver.value,d.rows.value)
    opened=add(driver.value,localRows.value)
    temp hidden=add(driver.value,alias.value)
}
let byClosed=total(pairs.value group by pairs.closed)
let byOpened=total(pairs.value group by pairs.opened)
let (first,second)=split(pairs.closed)
let (third,fourth)=split(pairs.opened)
let merged=[...alias,...localRows]
let other=[...localRows,...localRows]
"#,
    );
    let built = Frontend::new(no_sql).compile(&repo)?;
    let table = |name| &built.names.tables[&format!("main.tlane:{name}")];
    let expected = Set::from(["@input/".to_owned()]);
    for (selected, local) in [
        ("alias", "localRows"),
        ("selected", "ignored"),
        ("first", "third"),
        ("second", "fourth"),
        ("byClosed", "byOpened"),
        ("merged", "other"),
    ] {
        assert_eq!(table(selected).row, table(local).row, "{selected}");
        assert_eq!(table(selected).origins, expected, "{selected}");
        assert!(table(local).origins.is_empty(), "{local}");
    }
    let pairs = table("pairs");
    assert!(pairs.origins.is_empty());
    assert_eq!(pairs.column_origins.len(), 2);
    assert_eq!(pairs.column_origins["closed"], expected);
    assert_eq!(pairs.column_origins["hidden"], expected);
    Ok(())
}

#[test]
fn loop_consumes_only_the_temporary_column_used_to_stop() -> Result<()> {
    let program = r#"
let seed=[1]
let looped=loop(max_iters=2) until flags.TEST > 0 {
    let flags=seed extend {
        temp upper=add(seed.value,alias.value)
        temp lower=add(seed.value,localRows.value)
    }
    return flags
}
"#;
    let mut frontend = Frontend::new(no_sql);
    for field in ["lower", "upper", "lower"] {
        let repo = project(&program.replace("TEST", field));
        let built = frontend.compile(&repo)?;
        let selected = &built.names.tables["main.tlane:looped"];
        assert_eq!(selected.origins.contains("@input/"), field == "upper", "loop until {field}");
        assert!(!selected.columns.contains_key("upper"));
        assert!(!selected.columns.contains_key("lower"));
    }
    Ok(())
}

#[test]
fn upstream_calls_of_an_actor_come_first() -> Result<()> {
    // Regression: files took part in the order of their names alone. A file
    // that sorts before `@` took the first call, and the actor started over.
    for file in ["main.tlane", "01_main.tlane"] {
        let mut repo = project("");
        repo.add("@input/ops.py", "class Sum:\n    def __call__(self,x:int)->int:\n        return x\n");
        let source = "from \"ops.py\" import Sum\nactor acc=Sum()\nlet rows=[7]\nlet first=acc(rows.value)";
        repo.add("@input/source.tlane", source);
        repo.add(file, "import \"@input/source.tlane\" as d\nlet ys=[5]\nlet second=d.acc(ys.value)");
        let built = Frontend::new(no_sql).compile(&repo)?;
        let node = |name: String| &built.graph.nodes[&built.names.tables[&name].row.node];
        let first = node("@input/source.tlane:first".into());
        let second = node(format!("{file}:second"));
        assert!(!first.inputs.contains_key(tl_graph::ACTOR_STATE), "{file}");
        assert_eq!(second.inputs[tl_graph::ACTOR_STATE].node, first.id, "{file}");
    }
    Ok(())
}
