//! Only blob columns that meet a differently represented column widen.
use super::*;
use datafusion::execution::SessionStateBuilder;
use tl_graph::{Field as Logical, TypeSpec};

fn widened(sql: &str) -> Result<Vec<(String, Vec<usize>)>> {
    let blob = || TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let names = ["a", "b", "c", "d", "id"];
    let fields: Vec<_> = names[..4].iter().map(|n| Logical::new(*n, blob())).collect();
    let mut t = fields.clone();
    t.push(Logical::new("id", TypeSpec::Int));
    // t: a and c are inline only, b and d are descriptors only. u.x is mixed.
    let t = InputSchema::stored(t, 4, &Map::from([(0, 4), (2, 4)]))?;
    let u = InputSchema::stored(
        vec![Logical::new("x", blob()), Logical::new("id", TypeSpec::Int)],
        4,
        &Map::from([(0, 2)]),
    )?;
    let v = InputSchema::from(vec![Logical::new("y", blob())]);
    let w = InputSchema::from(vec![Logical::new("raw", TypeSpec::Bytes), Logical::new("id", TypeSpec::Int)]);
    let inputs = [
        (TableReference::bare("t"), &t),
        (TableReference::bare("u"), &u),
        (TableReference::bare("v"), &v),
        (TableReference::bare("w"), &w),
    ];
    let context = SessionContext::new_with_state(schema::session(SessionStateBuilder::new(), 1)?);
    let request = tl_api::Query { statement: sql.into(), parameters: Default::default() };
    let query = PreparedQuery::parse(&request)?;
    let started = std::time::Instant::now();
    let widen = widen(&context, &query, &inputs)?;
    eprintln!("widen trace {:?}: {sql}", started.elapsed());
    let tables = inputs.iter().map(|(name, input)| (name.to_string(), widen.table(name, input)));
    Ok(tables.filter(|(_, cols)| !cols.is_empty()).map(|(t, cols)| (t, cols.into_iter().collect())).collect())
}

fn cols(entries: &[(&str, &[usize])]) -> Vec<(String, Vec<usize>)> {
    entries.iter().map(|(t, c)| (t.to_string(), c.to_vec())).collect()
}

#[test]
fn unrelated_blob_columns_keep_their_native_layout() -> Result<()> {
    for (sql, expected) in [
        ("SELECT a, b, COALESCE(c, d) AS m FROM t", cols(&[("t", &[2, 3])])),
        ("SELECT a, b, c, d FROM t ORDER BY id", cols(&[])),
        ("SELECT a, c FROM t WHERE a = c", cols(&[])),
        ("SELECT t.a, u.x FROM t JOIN u ON t.id = u.id", cols(&[])),
        ("SELECT a FROM t UNION ALL SELECT b FROM t", cols(&[("t", &[0, 1])])),
        ("SELECT a FROM t UNION ALL SELECT x FROM u", cols(&[("t", &[0]), ("u", &[0])])),
        ("WITH w AS (SELECT c AS k FROM t) SELECT t.a FROM t JOIN w ON w.k = t.d", cols(&[("t", &[2, 3])])),
        ("SELECT a FROM t WHERE c IN (SELECT x FROM u)", cols(&[("t", &[2]), ("u", &[0])])),
        ("SELECT CASE WHEN id = 0 THEN a ELSE b END AS m, d FROM t", cols(&[("t", &[0, 1])])),
        ("SELECT max(c) AS m FROM t GROUP BY id HAVING max(c) = max(d)", cols(&[("t", &[2, 3])])),
        // Two hops: a meets c (same layout), then c meets d.
        ("SELECT COALESCE(a, c) AS p, COALESCE(c, d) AS q FROM t", cols(&[("t", &[0, 2, 3])])),
        // Equal descriptor layouts never widen, even across tables.
        ("SELECT COALESCE(t.b, v.y) AS m FROM t, v", cols(&[])),
        // A descriptor meeting non-blob bytes widens; its unrelated siblings do not.
        ("SELECT a, d FROM t WHERE b = X'00'", cols(&[("t", &[1])])),
        ("SELECT b FROM t UNION ALL SELECT raw FROM w", cols(&[("t", &[1])])),
        // The tagged layout cannot coalesce with bytes: the trace fails closed.
        (
            "SELECT a, COALESCE(b, w.raw) AS m FROM t JOIN w ON t.id = w.id",
            cols(&[("t", &[0, 1, 2, 3]), ("u", &[0]), ("v", &[0])]),
        ),
        ("SELECT a FROM t WHERE CAST(d AS BYTEA) = X'00'", cols(&[("t", &[3])])),
        // A correlated reference is not traced: widen every blob column.
        (
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = t.b)",
            cols(&[("t", &[0, 1, 2, 3]), ("u", &[0]), ("v", &[0])]),
        ),
    ] {
        assert_eq!(widened(sql)?, expected, "{sql}");
    }
    Ok(())
}

// Evidence for the saving: a widened inline column carries a null 52-byte
// descriptor branch per row, which an unrelated narrow column never allocates.
#[test]
fn widening_an_inline_column_allocates_a_descriptor_branch() -> Result<()> {
    use arrow_array::{Array, BinaryArray};
    let rows = 4096;
    let narrow: arrow_array::ArrayRef =
        Arc::new(BinaryArray::from_iter_values((0..rows).map(|_| [1u8; 100])));
    let schema = vec![Logical::new("x", TypeSpec::Blob)];
    let input = InputSchema::stored(schema, rows as u64, &Map::from([(0, rows as u64)]))?;
    let bound = types::bound(&input)?;
    let wide = bind(&input, &bound, &Set::from([0]))?;
    let mixed = super::super::mixed_column(&narrow, wide.field(0))?.expect("widened");
    let (before, after) = (narrow.get_array_memory_size(), mixed.get_array_memory_size());
    eprintln!("inline column of {rows} rows: narrow {before} bytes, widened {after} bytes");
    assert!(after >= before + rows * 52);
    Ok(())
}

// Descriptor-only inputs skip the trace unless the query can produce a
// non-blob binary value; then the meeting descriptor widens.
#[test]
fn descriptor_only_queries_trace_only_when_bytes_appear() -> Result<()> {
    let blob = || TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let files = InputSchema::from(vec![Logical::new("b", blob()), Logical::new("s", TypeSpec::Str)]);
    let raw = InputSchema::from(vec![Logical::new("b", blob()), Logical::new("y", TypeSpec::Bytes)]);
    let context = SessionContext::new_with_state(schema::session(SessionStateBuilder::new(), 1)?);
    for (sql, input, traced, widened) in [
        ("SELECT b, count(*) AS n FROM d WHERE lower(s) = 'x' GROUP BY b", &files, false, false),
        ("SELECT b FROM d WHERE b = X'00'", &files, true, true),
        ("SELECT b FROM d WHERE b = CAST(s AS BYTEA)", &files, true, true),
        ("SELECT b FROM d WHERE b = decode(s, 'hex')", &files, true, true),
        // Opaque uses stay cheap; any operation on a blob value is traced.
        ("SELECT b FROM d GROUP BY b HAVING count(b) > 1", &files, false, false),
        ("SELECT b FROM d WHERE b IS NOT NULL AND b = b ORDER BY b", &files, false, false),
        ("SELECT COALESCE(b, b) AS c FROM d", &files, false, false),
        ("SELECT length(b) AS n FROM d", &files, true, true),
        ("SELECT substr(b, 1, 2) AS p FROM d", &files, true, true),
        ("SELECT md5(b) AS h FROM d", &files, true, true),
        ("SELECT b || s AS j FROM d", &files, true, true),
        ("SELECT b FROM d WHERE b < b", &files, true, true),
        ("SELECT length(COALESCE(b, b)) AS n FROM d", &files, true, true),
        ("WITH w AS (SELECT b AS z FROM d) SELECT length(z) AS n FROM w", &files, true, true),
        ("WITH w AS (SELECT b AS s FROM d) SELECT lower(s) AS n FROM w", &files, true, true),
        ("SELECT b FROM d", &raw, true, false),
        ("SELECT b FROM d WHERE b = y", &raw, true, true),
        ("SELECT b FROM d UNION ALL SELECT y FROM d", &raw, true, true),
    ] {
        let request = tl_api::Query { statement: sql.into(), parameters: Default::default() };
        let query = PreparedQuery::parse(&request)?;
        let inputs = [(TableReference::bare("d"), input)];
        assert_eq!(
            super::super::gate::needs_trace(&query.statement, inputs.iter().map(|(_, i)| *i)),
            traced,
            "{sql}"
        );
        let widen = widen(&context, &query, &inputs)?;
        assert_eq!(widen.table(&inputs[0].0, input).contains(&0), widened, "{sql}");
    }
    Ok(())
}
