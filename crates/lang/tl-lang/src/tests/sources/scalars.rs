use super::{Frontend, InMemoryVfs, Map, Result, no_sql};
use tl_core::Set;
use tl_graph::{Compilation, Field, Schema, TypeSpec};

fn project(extra: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let dep = "[deps.input]\ngit='https://github.com/example/input'\nrev='v1'\n";
    repo.add("tl.toml", dep);
    repo.add("tl.lock", format!("{dep}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add(
        "@input/data.tlane",
        r#"let item=7
           let path="rows.jsonl"
           fn choose(x,y) { let a=x+1 return a }"#,
    );
    repo.add(
        "ops.py",
        r#"
class Shift:
    def __init__(self, base: int) -> None:
        self.base = base
    def __call__(self, x: int) -> int:
        return x+self.base
def add(x:int,y:int)->int:
    return x+y
"#,
    );
    let program = r#"
import "@input/data.tlane" as d
from "ops.py" import Shift,add
let local=7
let alias=d.item
let rows=[1,2]
"#;
    repo.add("main.tlane", format!("{program}{extra}"));
    repo
}

fn mounted() -> Set<String> {
    Set::from(["@input/".to_owned()])
}

fn compare(c: &Compilation, selected: &str, local: &str) {
    let first = &c.names.tables[&format!("main.tlane:{selected}")];
    let second = &c.names.tables[&format!("main.tlane:{local}")];
    assert_eq!(first.row, second.row, "logical identity for {selected}");
    assert_eq!(first.origins, mounted(), "mount for {selected}");
    assert!(second.origins.is_empty(), "local origin for {local}");
}

#[test]
fn folded_scalars_include_transitive_aliases_and_exclude_unused_arguments() -> Result<()> {
    let repo = project(
        r#"
let plus=alias+1
let chained=plus+1
let localPlus=local+1
let localChain=localPlus+1
let picked=d.choose(alias,local)
let ignored=d.choose(local,alias)
let listed=[8,alias]
let localList=[8,local]
"#,
    );
    let c = Frontend::new(no_sql).compile(&repo)?;
    compare(&c, "plus", "localPlus");
    compare(&c, "chained", "localChain");
    compare(&c, "picked", "ignored");
    compare(&c, "listed", "localList");
    Ok(())
}

#[test]
fn constant_fields_belong_to_individual_columns_through_projection() -> Result<()> {
    let repo = project(
        r#"
let mixed=[{left:1,right:1},{left:alias+1,right:local+1}]
let projected=add(mixed.left,1)
let other=add(mixed.right,1)
let nested={left:[local,alias],right:[local,local]}
"#,
    );
    let c = Frontend::new(no_sql).compile(&repo)?;
    for symbol in ["mixed", "nested"] {
        let t = &c.names.tables[&format!("main.tlane:{symbol}")];
        assert!(t.origins.is_empty(), "row domain for {symbol}");
        assert_eq!(t.column_origins, Map::from([("left".into(), mounted())]), "field for {symbol}");
    }
    let selected = &c.names.tables["main.tlane:projected"];
    assert_eq!(selected.origins, mounted());
    assert!(c.names.tables["main.tlane:other"].origins.is_empty());
    Ok(())
}

#[test]
fn folded_arguments_reach_leaf_and_constructor_calls() -> Result<()> {
    let repo = project(
        r#"
op pinned=Shift(alias)
op plain=Shift(local)
let computed=add(rows,alias+1)
let baseline=add(rows,local+1)
let remote=pinned(rows)
let own=plain(rows)
"#,
    );
    let c = Frontend::new(no_sql).compile(&repo)?;
    compare(&c, "computed", "baseline");
    compare(&c, "remote", "own");
    Ok(())
}

#[test]
fn constant_stop_expression_preserves_source() -> Result<()> {
    let repo = project(
        r#"
let closed=loop(max_iters=2) until alias>0 {let x=rows return x}
let opened=loop(max_iters=2) until local>0 {let x=rows return x}
"#,
    );
    let c = Frontend::new(no_sql).compile(&repo)?;
    compare(&c, "closed", "opened");
    Ok(())
}

#[test]
fn path_constant_is_selected_while_relative_uri_stays_in_callers_repository() -> Result<()> {
    let repo = project(
        r#"
let indirect:int=jsonl(d.path)
let direct:int=jsonl("rows.jsonl")
"#,
    );
    let c = Frontend::new(no_sql).compile(&repo)?;
    compare(&c, "indirect", "direct");
    Ok(())
}

#[test]
fn sql_constants_preserve_the_origin_of_the_selected_scalar() -> Result<()> {
    let repo = project(
        r#"
let filtered=sql`SELECT value FROM ${rows} WHERE value<${alias}`
let accepted=sql`SELECT value FROM ${rows} WHERE value<${local}`
let projected=sql`SELECT ${d.item} AS value`
let anonymous=sql`SELECT 7 AS value`
"#,
    );
    let c = Frontend::new(|_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("value", TypeSpec::Int)]))
        .compile(&repo)?;
    compare(&c, "filtered", "accepted");
    compare(&c, "projected", "anonymous");
    Ok(())
}

#[test]
fn sql_constants_keep_their_declared_type() -> Result<()> {
    // Regression: `2` for a float divided integers, and bytes were compared
    // as their base64 text.
    let repo = project(
        r#"
let two: float = 2
let maybe: float? = -3
let half: float = 0.5
let count = 2
let hi: bytes = "aGk="
let day: timestamp = "2024-01-02T03:04:05+02:00"
let a=sql`SELECT ${two} AS value`
let b=sql`SELECT ${maybe} AS value`
let c=sql`SELECT ${half} AS value`
let g=sql`SELECT ${count} AS value`
let e=sql`SELECT ${hi} AS value`
let f=sql`SELECT ${day} AS value`
"#,
    );
    let c = Frontend::new(|_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("value", TypeSpec::Int)]))
        .compile(&repo)?;
    for (name, expected) in [
        ("a", "SELECT 2.0 AS "),
        ("b", "SELECT -3.0 AS "),
        ("c", "SELECT 0.5 AS "),
        ("g", "SELECT 2 AS "),
        ("e", "SELECT X'6869' AS "),
        ("f", "SELECT TIMESTAMP(6) '2024-01-02T03:04:05+02:00' AS "),
    ] {
        let id = &c.names.tables[&format!("main.tlane:{name}")].row.node;
        let tl_graph::OpKind::Sql(spec) = &c.graph.nodes[id].kind else { panic!("{name}") };
        assert!(spec.query.starts_with(expected), "{name}: {}", spec.query);
    }
    Ok(())
}
