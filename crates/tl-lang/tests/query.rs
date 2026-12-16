use tl_core::*;
use tl_lang::query::{Validation, lower};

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
fn compile(query: &str) -> Result<OpNode> {
    let tables = Map::from([("tab".to_owned(), port("t", "a b")), ("other".to_owned(), port("o", "a b"))]);
    lower(query, &tables, &Map::new(), Validation::Preview)
}

#[test]
fn showcase_queries() {
    let sqls = include_str!("../../../docs/example/pipeline.tlane")
        .split("sql`")
        .skip(1)
        .filter_map(|s| Some(s.split_once('`')?.0))
        .filter(|s| s.contains("SELECT"))
        .collect::<Vec<_>>();
    assert_eq!(sqls.len(), 4);
    let tables = [
        ("curated_clips", "id speaker clean_text snr_db cer"),
        ("prompts", "id text"),
        ("bge.embeddings", "id vec"),
        ("prep.curated_clips", "id snr_db"),
        ("all_metrics", "step loss"),
        ("baseline_metrics", "step loss"),
        ("live_orders", "qty price_cents account fee_cents"),
    ]
    .map(|(n, c)| (n.to_owned(), port(n, c)))
    .into();
    let constants = Map::from([("min_snr".to_owned(), "12.0".to_owned())]);
    let views: Vec<_> =
        sqls.iter().map(|s| lower(s, &tables, &constants, Validation::Preview).unwrap()).collect();
    assert_eq!(views[0].outputs[""].last().unwrap().ty, TypeSpec::Int);
    assert_eq!(views[1].outputs[""][3].ty, TypeSpec::List(Box::new(TypeSpec::Float)));
    assert_eq!(views[2].outputs[""][3].ty, TypeSpec::Float);
    assert_eq!(spec(&views[3]).columns[0], ["account", "qty", "fee_cents"]);
    assert!(views.iter().all(|v| spec(v).incremental));
}

#[test]
fn names_and_layout_do_not_affect_keys() {
    let original = compile("SELECT t.a AS n FROM ${tab} t WHERE t.a > 0").unwrap();
    let tables = Map::from([("new".to_owned(), port("t", "x y"))]);
    let renamed = lower(
        "select t2.x as newname -- foo\nfrom ${new} as t2 where t2.x>0",
        &tables,
        &Map::new(),
        Validation::Simple,
    )
    .unwrap();
    assert_eq!(original.id, renamed.id);
    assert_eq!(original.inputs["$in0.0"].column, Some(0));
    assert_eq!(original.inputs.len(), 2);
    assert_eq!(spec(&original).columns[0], ["a"]);
    assert!(spec(&original).mask);
    assert!(spec(&renamed).query.contains("\"$in0\" AS t2"));
    assert_ne!(original.id, compile("SELECT t.a AS n FROM ${tab} t WHERE t.a>1").unwrap().id);
    assert_ne!(original.id, compile("SELECT t.b AS n FROM ${tab} t WHERE t.b>0").unwrap().id);
}

#[test]
fn nested_aliases_subqueries_and_wildcards() {
    let joined = compile("SELECT t.* FROM ${tab} t JOIN ${other} o USING (a)").unwrap();
    assert_eq!(spec(&joined).columns[0], ["a", "b"]);
    assert_eq!(spec(&joined).columns[1], ["a"]);
    let query = "SELECT t.b FROM ${tab} t WHERE EXISTS (SELECT 1 FROM ${other} o WHERE o.a=t.a)";
    let subquery = compile(query).unwrap();
    assert_eq!(spec(&subquery).columns[0], ["b", "a"]);
    assert_eq!(spec(&subquery).columns[1], ["a"]);
    let derived = compile("SELECT a FROM (SELECT a FROM ${tab}) t ORDER BY a").unwrap();
    assert_eq!(derived.outputs[""][0].ty, TypeSpec::Int);
    let pipeline = compile("SELECT count(*) AS n FROM ${tab}").unwrap();
    assert!(spec(&pipeline).columns[0].is_empty());
    assert_eq!(pipeline.inputs.len(), 1);
}

#[test]
fn constants_are_bound_literals() {
    let lower = |literal: &str| {
        lower(
            "SELECT ${v} AS s, '${missing}' AS literal -- ${skip}\n",
            &Map::new(),
            &Map::from([("v".to_owned(), literal.to_owned())]),
            Validation::Simple,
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
        assert!(compile(s).is_err(), "{s}")
    }
}

#[test]
fn temp_columns_fail_everywhere() {
    let mut t = port("row", "a b");
    t.temp.insert("b".to_owned());
    let check = |s: &str, t: &PortRef| {
        lower(s, &Map::from([("t".to_owned(), t.clone())]), &Map::new(), Validation::Simple)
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
fn follow_is_classified_from_the_entire_ast() {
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
        assert!(!spec(&compile(q).unwrap()).incremental, "{q}");
    }
    let partitioned = compile("SELECT sum(a) OVER (PARTITION BY b) AS s FROM ${tab}").unwrap();
    assert!(spec(&partitioned).incremental);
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
    let check = |s: &str| lower(s, &tables, &Map::new(), Validation::Logical(&Validator));
    assert_eq!(check("SELECT a+3.0 AS x FROM ${tab}").unwrap().outputs[""][0].ty, TypeSpec::Float);
    assert!(matches!(check("SELECT bad(a) FROM ${tab}"), Err(Error::Schema(_))));
}

#[test]
fn interpolation_respects_sql_tokens() {
    use tl_lang::query::references;
    assert_eq!(
        references("SELECT '${ignored}', ${name} -- ${comment}\n FROM ${ mod.table }").unwrap(),
        ["name", "mod.table"]
    );
    for malformed in ["${}", "${two words}", "${.tab}", "${tab.}", "${tab..x}", "${missing"] {
        assert!(references(malformed).is_err(), "{malformed}");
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
    let (graph, src) = tl_lang::compile(&repo).unwrap();
    let node = &graph.nodes[&src.tables["reader.tlane:accepted"].row.node];
    assert_eq!(spec(node).columns[0], ["name", "score"]);
    assert_eq!(node.inputs["$in0"], src.tables["input.tlane:ratings"].row);
    assert!(spec(node).query.contains("score >= 3"));
    assert!(spec(node).query.contains("'${accepted}'"));
}

#[test]
fn interpolation_supports_scalar_literals_and_units() {
    let literal=compile(r#"SELECT ${1} AS a, ${"don't"} AS b, ${none} AS c, ${true} AS d, ${-2.25} AS e, ${4KB} AS f, ${5m} AS g"#).unwrap();
    let direct =
        compile("SELECT 1 AS a, 'don''t' AS b, NULL AS c, TRUE AS d, -2.25 AS e, 4096 AS f, 300.0 AS g")
            .unwrap();
    assert_eq!(literal.id, direct.id, "{}", spec(&literal).query);
    assert!(literal.inputs.is_empty());
    assert!(compile("SELECT ${2 + 3} AS n").is_err());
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
let b = {{ from a enriched=plus(a.value, scalar.value) score=plus(a.value, 1) }}
let scalar=total(stream(view.value))
let view=sql`SELECT {projection} AS value FROM ${{b}} t`
"#
            ),
        );
        tl_lang::compile(&repo)
    };
    for column in ["value", "score", "t.score"] {
        let (graph, src) = compile_view(column).unwrap();
        let view = &graph.nodes[&src.tables["graph.tlane:view"].row.node];
        assert_eq!(spec(view).columns[0].len(), 1);
        assert_ne!(view.inputs["$in0.0"], src.tables["graph.tlane:b"].columns["enriched"]);
    }
    let cycle = compile_view("enriched").unwrap_err().to_string();
    assert!(cycle.contains("cycle"), "{cycle}");
}
