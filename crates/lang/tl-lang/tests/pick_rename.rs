#[path = "fixtures/mod.rs"]
mod fixtures;

use tl_core::{Map, Result, Set};
use tl_graph::{Compilation, Field, OpKind, PortRef, Schema, TypeSpec};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;
use tl_syntax::format;

fn compile(source: &str) -> Result<Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", source);
    Frontend::new(fixtures::no_sql).compile(&repo)
}

fn table<'a>(c: &'a Compilation, name: &str) -> &'a PortRef {
    &c.names.tables[&format!("main.tlane:{name}")]
}

fn optional(name: &str, ty: TypeSpec) -> Field {
    Field::new(name, TypeSpec::Nullable(Box::new(ty)))
}

#[test]
fn valid_renames_parse_and_round_trip_through_formatter() -> Result<()> {
    for (input, expected) in [
        ("let v=a pick{x as y,z}", "let v = a pick { x as y, z }\n"),
        ("let v=a pick{a as b,b as a,}", "let v = a pick { a as b, b as a, }\n"),
        ("let v=a pick{pick as omit,omit as pick}", "let v = a pick { pick as omit, omit as pick }\n"),
        (
            "let v=[...a,...b]pick{id as uid,aug ? as flag,}",
            "let v = [...a, ...b] pick { id as uid, aug? as flag, }\n",
        ),
    ] {
        let formatted = format(input)?;
        assert_eq!(formatted, expected, "{input}");
        assert_eq!(format(&formatted)?, formatted, "{input}");
    }
    let comments = "let v=[...a,...b]pick{id as /* rename */ uid,// note\naug? as flag}";
    let formatted = format(comments)?;
    assert!(formatted.contains("id as /* rename */ uid, // note"), "{formatted}");
    assert!(formatted.contains("aug? as flag,"), "{formatted}");
    assert_eq!(format(&formatted)?, formatted);

    let wide = format!(
        "let v = a pick {{ {} }}",
        (0..30).map(|i| format!("src{i} as dst{i}")).collect::<Vec<_>>().join(",")
    );
    let formatted = format(&wide)?;
    assert!(formatted.contains("  src29 as dst29,\n}"), "{formatted}");
    assert_eq!(format(&formatted)?, formatted);
    Ok(())
}

#[test]
fn invalid_renames_are_rejected_by_parser_and_formatter() {
    for expr in [
        "a omit { x as y }",
        "a pick { x as x }",
        "[...a, ...b] pick { x? as x }",
        "a pick { x as p, x as q }",
        "a pick { x as p, y as p }",
        "a pick { x as y, y }",
        "a pick { y, x as y }",
        "[...a, ...b] pick { aug as flag? }",
        "a pick { x as int }",
        "a pick { x as _hidden }",
        "a pick { x as }",
        "a pick { as y }",
        "a pick { x as y as z }",
        "a pick { x? as y }",
        "[...a pick { x? as y }, ...b]",
        "[...a, ...b] omit { x as y }",
    ] {
        let source = format!("external a: {{ x: int y: int }} external b: {{ x: int }} let out = {expr}");
        assert!(format(&source).is_err(), "formatter accepted: {expr}");
        assert!(compile(&source).is_err(), "compiler accepted: {expr}");
    }
}

#[test]
fn rename_adds_no_node_and_remaps_columns_and_temp_metadata() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def inc(x: int) -> int: return x + 1\n");
    let c = compile_with(
        &mut repo,
        r#"from "ops.py" import inc
external a: { key id: int, x: int, note: str }
let ext = a extend { temp secret_col = inc(a.x) }
let renamed = ext pick { x as amount, id as uid, secret_col as hidden }
let swapped = a pick { x as note, note as x }
let pure_reorder = a pick { note, x, id }
"#,
    )?;
    let ext = table(&c, "ext");
    let renamed = table(&c, "renamed");
    assert_eq!(renamed.row, ext.row);
    assert_eq!(
        renamed.schema,
        [
            Field::new("amount", TypeSpec::Int),
            Field { name: "uid".into(), ty: TypeSpec::Int, key: true },
            Field::new("hidden", TypeSpec::Int),
        ]
    );
    assert_eq!(renamed.columns["amount"], ext.columns["x"]);
    assert_eq!(renamed.columns["uid"], ext.columns["id"]);
    assert_eq!(renamed.columns["hidden"], ext.columns["secret_col"]);
    assert_eq!(renamed.temp, Set::from(["hidden".to_owned()]));
    assert!(!renamed.temp.contains("secret_col"));
    let swapped = table(&c, "swapped");
    assert_eq!(swapped.columns["note"], table(&c, "a").columns["x"]);
    assert_eq!(swapped.columns["x"], table(&c, "a").columns["note"]);
    assert_eq!(table(&c, "pure_reorder").row, table(&c, "a").row);
    // Only external a + inc(a.x); zero nodes added for pick renames.
    assert_eq!(c.graph.nodes.len(), 2);

    // Renamed temp column must still be rejected as a stored spread optional supplier and latest input.
    let mut repo2 = InMemoryVfs::default();
    repo2
        .add("ops.py", "def mark(x: int) -> bool: return x > 0\ndef use(a: int, b: bool) -> int: return a\n");
    let err = compile_with(
        &mut repo2,
        r#"from "ops.py" import mark, use
external a: { id: int }
external b: { id: int }
let src = a extend { temp t = mark(a.id) } pick { id, t as flag }
let mixed = [...src, ...b] pick { id, flag? }
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("flag"), "{err}");

    let err = compile_with(
        &mut repo2,
        r#"from "ops.py" import mark, use
external a: { id: int }
let src = a extend { temp t = mark(a.id) } pick { id, t as flag }
let out = use(a.id, latest(src.flag))
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("temp"), "{err}");
    Ok(())
}

fn compile_with(repo: &mut InMemoryVfs, source: &str) -> Result<Compilation> {
    repo.add("main.tlane", source);
    Frontend::new(fixtures::no_sql).compile(repo)
}

#[test]
fn renamed_column_preserves_column_origins() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    let entry = "[deps.dep]\ngit='https://github.com/acme/dep'\nrev='v1'\n";
    repo.add("tl.toml", entry);
    repo.add("tl.lock", format!("{entry}sha='0123456789abcdef0123456789abcdef01234567'\n"));
    repo.add("@dep/data.tlane", "let base = [{ a: 1, b: 2 }]\n");
    repo.add("ops.py", "def take(x: int) -> int: return x\n");
    let c = compile_with(
        &mut repo,
        r#"import "@dep/data.tlane" as dep
from "ops.py" import take
let local = [{ x: 10 }]
let ext = local extend { y = take(dep.base.a) }
let renamed = ext pick { x, y as from_dep }
"#,
    )?;
    let renamed = table(&c, "renamed");
    assert_eq!(renamed.column_origins.get("from_dep"), Some(&Set::from(["@dep/".to_owned()])));
    assert!(!renamed.column_origins.contains_key("y"));
    Ok(())
}

#[test]
fn nominal_record_identity_clears_on_rename_or_swap_and_persists_on_reorder() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "ops/route.py",
        "from ._types import Left, Right\n\
         def route(item: Left | Right) -> int: return 1\n",
    );
    let types = r#"type Left { a: int, b: int }
type Right { a: int, b: int }
from "ops/route.py" import route
external raw: Left
"#;
    repo.add("main.tlane", format!("{types}let r = raw pick {{ b, a }}\nlet out = route(r)\n"));
    for (p, s) in tl_lang::generate(&repo)? {
        repo.add(&p, s);
    }
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    assert_eq!(table(&c, "out").schema, [Field::new("value", TypeSpec::Int)]);

    // Renaming or swapping clears nominal record identity so union disambiguation fails.
    for expr in ["raw pick { a as x, b }", "raw pick { a as b, b as a }"] {
        repo.add("main.tlane", format!("{types}let r = {expr}\nlet out = route(r)\n"));
        assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_err(), "{expr}");
    }

    // Rename followed by rename-back restores identical (name -> InputRef) mapping.
    repo.add(
        "main.tlane",
        format!("{types}let r = raw pick {{ a as x, b }} pick {{ x as a, b }}\nlet out = route(r)\n"),
    );
    assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_ok());
    Ok(())
}

#[test]
fn spreads_deduplicate_renamed_views_and_preserve_optional_nullability_and_order() -> Result<()> {
    let c = compile(
        r#"external a: { x: int, text: str }
external b: { y: int, text: str, aug: bool }
let base = [...a pick { x as id, text }, ...b pick { y as id, text }]
let renamed = [...a pick { x as id, text }, ...b pick { y as id, text }] pick { id as uid, text as body }
let opt_first = [...a pick { x as id, text }, ...b pick { y as id, text, aug }] pick { id as uid, aug? as flag, text as body }
let opt_second = [...a pick { x as id, text }, ...b pick { y as id, text, aug }] pick { text as body, id as uid, aug? as flag }
let chained_opt = [...b, ...b] pick { y as id, aug? as f1 } pick { id, f1 as f2 }
"#,
    )?;
    assert_eq!(table(&c, "base").row, table(&c, "renamed").row);
    assert_eq!(
        table(&c, "renamed").schema,
        [Field::new("uid", TypeSpec::Int), Field::new("body", TypeSpec::Str)]
    );
    assert_eq!(table(&c, "renamed").columns["uid"], table(&c, "base").columns["id"]);
    assert_eq!(
        table(&c, "opt_first").schema,
        [
            Field::new("uid", TypeSpec::Int),
            optional("flag", TypeSpec::Bool),
            Field::new("body", TypeSpec::Str)
        ]
    );
    assert_eq!(
        table(&c, "opt_second").schema,
        [
            Field::new("body", TypeSpec::Str),
            Field::new("uid", TypeSpec::Int),
            optional("flag", TypeSpec::Bool)
        ]
    );
    assert_eq!(table(&c, "opt_first").row, table(&c, "opt_second").row);
    assert_eq!(table(&c, "opt_first").columns, table(&c, "opt_second").columns);
    assert_eq!(
        table(&c, "chained_opt").schema,
        [Field::new("id", TypeSpec::Int), optional("f2", TypeSpec::Bool)]
    );

    let err = compile(
        "external a: { id: int } external b: { id: int }
         let out = [...a, ...b] pick { id, typo? as flag }",
    )
    .unwrap_err();
    assert!(err.to_string().contains("typo"), "{err}");
    Ok(())
}

#[test]
fn downstream_extend_scalar_sql_tune_and_loop_seed_see_renamed_columns() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def double(x: int) -> int: return x * 2\n");
    let sql = |query: &str, schemas: &Map<String, Schema>| -> Result<Schema> {
        assert!(query.contains("amount"), "SQL did not see renamed column: {query}");
        let cols = &schemas["$in0"];
        assert!(cols.iter().any(|f| f.name == "amount"), "{cols:?}");
        Ok(vec![Field::new("amount", TypeSpec::Int)])
    };
    repo.add(
        "main.tlane",
        r#"from "ops.py" import double
external a: { x: int, y: int }
let scalar_src = a pick { x as value }
let doubled = double(scalar_src)
let view = a pick { x as amount, y as other } extend {
  dbl = double(view.amount)
}
let queried = sql`SELECT amount FROM ${view}`
let looped = loop(max_iters = 2) {
  let state = [...view pick { amount as cur }, ...next_val pick { value as cur }]
  let next_val = double(state.cur)
  return state
}
tune view.amount { cost_per_1k_rows = 1.0 }
"#,
    );
    let c = Frontend::new(sql).compile(&repo)?;
    assert!(matches!(c.graph.nodes[&table(&c, "doubled").row.node].kind, OpKind::Compute { .. }));
    assert!(matches!(c.graph.nodes[&table(&c, "queried").row.node].kind, OpKind::Sql(_)));
    assert_eq!(table(&c, "view").schema[0].name, "amount");
    assert_eq!(table(&c, "looped").schema, [Field::new("cur", TypeSpec::Int)]);
    Ok(())
}
