mod ordering;
mod pipelines;
mod values;

use crate::SqlLogicalValidator;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, InputRef, LineageId, OpKind, OpNode, PortRef, Schema, SqlSpec, TypeSpec};
use tl_source::InMemoryVfs;

fn lower(
    query: &str,
    tables: &Map<String, PortRef>,
    constants: &Map<usize, String>,
    validator: &dyn SqlLogicalValidator,
) -> Result<OpNode> {
    crate::query::lower(query, tables, constants, validator, &mut Default::default())
}

fn port(id: &str, columns: &str) -> PortRef {
    let row = InputRef { node: LineageId(id.to_owned()), ..Default::default() };
    let schema: Vec<_> = columns
        .split_whitespace()
        .map(|name| {
            Field::new(
                name,
                match name {
                    "qty" | "step" | "fee_cents" | "a" | "x" => TypeSpec::Int,
                    "loss" | "snr_db" | "cer" => TypeSpec::Float,
                    "vec" => TypeSpec::List(Box::new(TypeSpec::Float)),
                    _ => TypeSpec::Str,
                },
            )
        })
        .collect();
    let columns = schema.iter().enumerate().map(|(i, f)| (f.name.clone(), row.at(i))).collect();
    PortRef { row, schema, columns, ..Default::default() }
}

fn spec(n: &OpNode) -> &SqlSpec {
    let OpKind::Sql(spec) = &n.kind else { panic!("expected SQL") };
    spec
}
// These tests inspect bound inputs and query identity only. Schema tests
// below supply explicit results and check how the compiler uses them.
fn bindings_only(_: &str, _: &Map<String, Schema>) -> Result<Schema> {
    Ok(Vec::new())
}

fn bind(query: &str) -> Result<OpNode> {
    let tables = Map::from([("tab".to_owned(), port("t", "a b")), ("other".to_owned(), port("o", "a b"))]);
    lower(query, &tables, &Map::new(), &bindings_only)
}

#[test]
fn names_and_layout_do_not_affect_keys() {
    let original = bind("SELECT t.a AS n FROM ${tab} t WHERE t.a > 0").unwrap();
    let tables = Map::from([("new".to_owned(), port("t", "x y"))]);
    let renamed = lower(
        "select t2.x as newname -- foo\nfrom ${new} as t2 where t2.x>0",
        &tables,
        &Map::new(),
        &bindings_only,
    )
    .unwrap();
    assert_eq!(original.id, renamed.id);
    assert_eq!(original.inputs["$in0.0"].column, Some(0));
    assert_eq!(original.inputs.len(), 2);
    assert_eq!(spec(&original).columns[0], ["a"]);
    assert!(spec(&original).mask);
    assert!(spec(&renamed).query.contains("\"$in0\" AS t2"));
    assert_ne!(original.id, bind("SELECT t.a AS n FROM ${tab} t WHERE t.a>1").unwrap().id);
    assert_ne!(original.id, bind("SELECT t.b AS n FROM ${tab} t WHERE t.b>0").unwrap().id);
}

#[test]
fn nested_aliases_subqueries_and_wildcards() {
    let joined = bind("SELECT t.* FROM ${tab} t JOIN ${other} o USING (a)").unwrap();
    assert_eq!(spec(&joined).columns[0], ["a", "b"]);
    assert_eq!(spec(&joined).columns[1], ["a"]);
    let query = "SELECT t.b FROM ${tab} t WHERE EXISTS (SELECT 1 FROM ${other} o WHERE o.a=t.a)";
    let subquery = bind(query).unwrap();
    assert_eq!(spec(&subquery).columns[0], ["b", "a"]);
    assert_eq!(spec(&subquery).columns[1], ["a"]);
    let derived = bind("SELECT a FROM (SELECT a FROM ${tab}) t ORDER BY a").unwrap();
    assert_eq!(spec(&derived).columns[0], ["a"]);
    let pipeline = bind("SELECT count(*) AS n FROM ${tab}").unwrap();
    assert!(spec(&pipeline).columns[0].is_empty());
    assert_eq!(pipeline.inputs.len(), 1);
    let provenance = bind("SELECT t._source FROM ${tab} t JOIN ${other} o USING (a)").unwrap();
    assert_eq!(spec(&provenance).system_inputs, ["$in0".into()].into());
    let literal = bind("SELECT '_source' FROM ${tab}").unwrap();
    assert!(spec(&literal).system_inputs.is_empty());
}

#[test]
fn nested_queries_bind_names_and_validate_the_complete_view_once() {
    let calls = std::cell::Cell::new(0);
    let validator = |sql: &str, inputs: &Map<String, Schema>| {
        calls.set(calls.get() + 1);
        assert!(sql.contains("WITH c"));
        assert!(sql.contains("ORDER BY result"));
        assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
        Ok(vec![Field::new("result", TypeSpec::Float)])
    };
    let tables = Map::from([("tab".to_owned(), port("t", "a b"))]);
    let query = "WITH c(price) AS (SELECT a + 1.5 FROM ${tab})
        SELECT d.amount AS result FROM (SELECT price FROM c) d(amount) ORDER BY result";
    let view = lower(query, &tables, &Map::new(), &validator).unwrap();
    assert_eq!(calls.get(), 1);
    assert_eq!(spec(&view).columns[0], ["a"]);
    assert_eq!(view.outputs[""][0], Field::new("result", TypeSpec::Float));
}

#[test]
fn mask_requires_a_column_projection() {
    let direct = bind("SELECT t.a FROM ${tab} t WHERE a > 0").unwrap();
    assert!(spec(&direct).mask);
    for expr in ["1", "a + 1", "a > 1"] {
        let view = bind(&format!("SELECT {expr} AS n FROM ${{tab}} WHERE a > 0")).unwrap();
        assert!(!spec(&view).mask, "{expr}");
    }
}

#[test]
fn constants_are_bound_literals() {
    let lower = |literal: &str| {
        lower(
            "SELECT ${v} AS s, '${missing}' AS literal -- ${skip}\n",
            &Map::new(),
            &Map::from([(0, literal.to_owned())]),
            &bindings_only,
        )
        .unwrap()
    };
    let quoted = lower(r#""abc'; DELETE FROM t --""#);
    assert!(spec(&quoted).query.contains("'abc''; DELETE FROM t --'"));
    assert_ne!(quoted.id, lower("2").id);
}

#[test]
fn forbid_unsafe_or_unresolved_sql() {
    for s in [
        "INSERT INTO users VALUES (1)",
        "SELECT a INTO user FROM ${tab}",
        "SELECT a FROM ${tab}; DROP TABLE t",
        "SELECT * FROM ${tab} UNION ALL SELECT * FROM ${other}",
        "SELECT * FROM UNNEST([1,2])",
        "SELECT UNNEST(a) FROM ${tab}",
        "WITH RECURSIVE c AS (SELECT 1) SELECT * FROM c",
        "WITH c AS (DELETE FROM t RETURNING a) SELECT * FROM c",
        "SELECT * FROM LATERAL (SELECT a FROM ${tab}) t",
        "SELECT x FROM ${tab}",
        "SELECT a FROM ${tab} t JOIN ${other} o ON t.a=o.a",
        "SELECT bad.a FROM ${tab} t",
        "SELECT a FROM ${undef}",
        "SELECT a FROM tab",
        "SELECT * FROM read_parquet('foo')",
        "SELECT )",
    ] {
        assert!(bind(s).is_err(), "{s}")
    }
}

#[test]
fn temp_columns_fail_everywhere() {
    let mut t = port("row", "a b");
    t.temp.insert("b".to_owned());
    let check = |s: &str, t: &PortRef| {
        lower(s, &Map::from([("t".to_owned(), t.clone())]), &Map::new(), &bindings_only)
    };
    for s in [
        "SELECT b FROM ${t}",
        "SELECT * FROM ${t}",
        "SELECT a FROM ${t} WHERE b IS NULL",
        "SELECT a FROM ${t} ORDER BY b",
        "SELECT a FROM ${t} WHERE a IN (SELECT b FROM ${t})",
    ] {
        assert!(check(s, &t).unwrap_err().to_string().contains("temp"), "{s}");
    }
    assert!(check("SELECT a FROM ${t}", &t).is_ok());
    t.ephemeral = true;
    assert!(check("SELECT a FROM ${t}", &t).is_err());
}

#[test]
fn incremental_sql_is_classified_from_the_entire_ast() {
    for q in [
        "SELECT median(a) AS n FROM ${tab}",
        "SELECT row_number() OVER () AS rn FROM ${tab}",
        "SELECT a FROM ${tab} ORDER BY a LIMIT 10",
        "SELECT a FROM ${tab} ORDER BY a OFFSET 1",
        "SELECT r.a FROM ${tab} l RIGHT JOIN ${other} r ON r.a=l.a",
        "SELECT r.a FROM ${tab} l FULL OUTER JOIN ${other} r ON r.a=l.a",
        "SELECT r.a FROM ${tab} l CROSS JOIN ${other} r",
        "WITH c AS (SELECT median(a) AS n FROM ${tab}) SELECT n FROM c",
    ] {
        assert!(!spec(&bind(q).unwrap()).incremental, "{q}");
    }
    let partitioned = bind("SELECT sum(a) OVER (PARTITION BY b) AS s FROM ${tab}").unwrap();
    assert!(spec(&partitioned).incremental);
    let grouped = bind("SELECT b, median(a) AS n FROM ${tab} GROUP BY b ORDER BY b").unwrap();
    assert!(spec(&grouped).incremental);
}

#[test]
fn logical_validation_is_authoritative() {
    struct Validator;
    impl SqlLogicalValidator for Validator {
        fn validate(&self, q: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
            assert_eq!(inputs["$in0"][0].name, "a");
            assert!(q.contains("\"$in0\""));
            if q.contains("bad") {
                return Err(Error::Schema("bad".to_owned()));
            }
            Ok(vec![Field::new("x", TypeSpec::Float)])
        }
    }
    let tables = Map::from([("tab".to_owned(), port("t", "a"))]);
    let check = |s: &str| lower(s, &tables, &Map::new(), &Validator);
    assert_eq!(check("SELECT a+3.0 AS x FROM ${tab}").unwrap().outputs[""][0].ty, TypeSpec::Float);
    assert!(matches!(check("SELECT bad(a) FROM ${tab}"), Err(Error::Schema(_))));
}

#[test]
fn interpolation_respects_sql_tokens() {
    use tl_syntax::sql_references;
    assert_eq!(
        sql_references("SELECT '${ignored}', ${name} -- ${comment}\n FROM ${ mod.table }").unwrap(),
        ["name", "mod.table"]
    );
    for malformed in ["${}", "${two words}", "${.tab}", "${tab.}", "${tab..x}", "${missing"] {
        assert!(sql_references(malformed).is_err(), "{malformed}");
    }
}

#[test]
fn compiler_distinguishes_inline_tables_from_constants_and_comments() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "input.tlane",
        r#"
        let min_score = 3
        let ratings = [{name: "fox", score: 2}, {name: "dove", score: 4}]
    "#,
    );
    repo.add(
        "reader.tlane",
        r#"
        import "input.tlane" as src
        let accepted = sql`
            SELECT name, '${accepted}' AS literal -- ${unknown}
            FROM ${src.ratings}
            WHERE score >= ${src.min_score}
        `
    "#,
    );
    let mut frontend = crate::Frontend::new(|_: &str, inputs: &Map<String, Schema>| {
        assert_eq!(inputs["$in0"][0].name, "name");
        Ok(vec![Field::new("name", TypeSpec::Str), Field::new("literal", TypeSpec::Str)])
    });
    let tl_graph::Compilation { graph, names: src } = frontend.compile(&repo).unwrap();
    let node = &graph.nodes[&src.tables["reader.tlane:accepted"].row.node];
    assert_eq!(spec(node).columns[0], ["name", "score"]);
    assert_eq!(node.inputs["$in0"], src.tables["input.tlane:ratings"].row);
    assert!(spec(node).query.contains("score >= 3"));
    assert!(spec(node).query.contains("'${accepted}'"));
}

#[test]
fn interpolation_supports_scalar_literals_and_units() {
    let literal=bind(r#"SELECT ${1} AS a, ${"don't"} AS b, ${none} AS c, ${true} AS d, ${-2.25} AS e, ${4KB} AS f, ${5m} AS g"#).unwrap();
    let direct =
        bind("SELECT 1 AS a, 'don''t' AS b, NULL AS c, TRUE AS d, -2.25 AS e, 4096 AS f, 300.0 AS g")
            .unwrap();
    assert_eq!(literal.id, direct.id, "{}", spec(&literal).query);
    assert!(literal.inputs.is_empty());
    assert!(bind("SELECT ${2 + 3} AS n").is_err());
}

#[test]
fn sql_resolves_only_referenced_columns_in_acyclic_feedback() {
    let compile_view = |projection: &str| {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "ops.py",
            r#"
from typing import Iterator
def plus(x:int,y:int)->int: return x+y
def total(items:Iterator[int])->int: return sum(items)
"#,
        );
        repo.add(
            "graph.tlane",
            format!(
                r#"
from "ops.py" import plus,total
let a = [1,2]
let b = a extend {{ enriched=plus(a.value, scalar.value) score=plus(a.value, 1) }}
let scalar=total(view.value group all)
let view=sql`SELECT {projection} AS value FROM ${{b}} t`
"#
            ),
        );
        let mut frontend = crate::Frontend::new(|query: &str, _: &Map<String, Schema>| {
            assert!(query.contains(&format!("SELECT {projection} AS value")));
            Ok(vec![Field::new("value", TypeSpec::Int)])
        });
        frontend.compile(&repo)
    };
    for column in ["value", "score", "t.score"] {
        let tl_graph::Compilation { graph, names: src } = compile_view(column).unwrap();
        let view = &graph.nodes[&src.tables["graph.tlane:view"].row.node];
        assert_eq!(spec(view).columns[0].len(), 1);
        assert_ne!(view.inputs["$in0.0"], src.tables["graph.tlane:b"].columns["enriched"]);
    }
    let cycle = compile_view("enriched").unwrap_err().to_string();
    assert!(cycle.contains("cycle"), "{cycle}");
}

#[test]
fn views_reject_explain_and_temporary_scalar_substitutions() {
    assert!(bind("EXPLAIN SELECT 1").is_err());
    for bindings in ["temp let x=42", "temp let t=42 let x=t"] {
        let mut repo = InMemoryVfs::default();
        repo.add("input.tlane", format!("{bindings} let y=sql`SELECT ${{x}} AS value`"));
        let err = crate::Frontend::new(bindings_only).compile(&repo).unwrap_err();
        assert!(err.to_string().contains("temp binding x in SQL"), "{err}");
    }
}

#[test]
fn scalar_binding_can_supply_both_a_relation_and_a_literal() {
    let mut repo = InMemoryVfs::default();
    repo.add("input.tlane", "let x=42 let y=sql`SELECT value FROM ${x} WHERE value = ${x}`");
    let tl_graph::Compilation { graph, names: src } =
        crate::Frontend::new(|_: &str, schemas: &Map<String, Schema>| Ok(schemas["$in0"].clone()))
            .compile(&repo)
            .unwrap();
    let node = &graph.nodes[&src.tables["input.tlane:y"].row.node];
    assert!(spec(node).query.contains("value = 42"));
    assert_eq!(node.inputs["$in0"], src.tables["input.tlane:x"].row);
}

#[test]
fn interpolation_numbers_use_pipeline_tokens_before_conversion() {
    for number in [
        "1 2",
        "1 0.1",
        "1/* split */2",
        "1 /* unit */ KB",
        "1 s",
        "1 KB",
        "1 e2",
        "1 . 2",
        "1_",
        "2__3",
        "1_.3",
        "1._3",
        "1_000_",
        "1e2KB",
        "1.",
        "1+2",
        "3 + 4",
        "- - 2",
    ] {
        let sql = format!("SELECT ${{{number}}} AS n");
        assert!(bind(&sql).is_err(), "accepted {number}");
        assert!(tl_syntax::format(&format!("let bad=sql`{sql}`")).is_err(), "formatted {number}");
    }
    let before = bind("SELECT ${- /* split */ 1_024KB} AS n, ${1_2.3_4e-1_0} AS f, ${1.5KB} AS s").unwrap();
    let direct = bind("SELECT -1048576 AS n, 1.234e-9 AS f, 1536 AS s").unwrap();
    assert_eq!(spec(&before).query, spec(&direct).query);
}

#[test]
fn interpolation_strings_are_json_even_next_to_sql_quotes() {
    let source = r#"SELECT '${"ignore\"this"}' AS x, ${"a\"}é'b"} AS y, ${"q\\\"z"} AS z FROM ${tab}"#;
    let direct = r#"SELECT '${"ignore\"this"}' AS x, 'a"}é''b' AS y, 'q\"z' AS z FROM ${tab}"#;
    assert_eq!(spec(&bind(source).unwrap()).query, spec(&bind(direct).unwrap()).query);
    assert_eq!(tl_syntax::sql_references(source).unwrap(), ["tab"]);
    for bad in [r#""a""b""#, r#""a\zb""#, r#""x" "y""#, r#""\ud800""#] {
        assert!(bind(&format!("SELECT ${{{bad}}} AS x")).is_err(), "accepted {bad}");
    }
    let pipeline = format!("let data=sql`\n{source}\n`");
    let formatted = tl_syntax::format(&pipeline).unwrap();
    assert!(formatted.contains(r#"${"a\"}é'b"}"#), "{formatted}");
    assert_eq!(formatted, tl_syntax::format(&formatted).unwrap());
}

#[test]
fn comments_in_interpolations_obey_pipeline_boundaries() {
    let source = "SELECT ${- // } \"\n 4KB} AS n, ${ /* } */ true} AS flag FROM ${ // x }\n tab }";
    assert_eq!(tl_syntax::sql_references(source).unwrap(), ["tab"]);
    let query = bind(source).unwrap();
    assert_eq!(spec(&query).query, "SELECT -4096 AS n, true AS flag FROM \"$in0\"");
}
