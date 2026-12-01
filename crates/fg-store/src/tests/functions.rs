use crate::{catalog::Catalog, objstore::Store, sql::query};
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use lance::deps::datafusion::arrow::compute::cast;
use std::sync::Arc;

#[tokio::test]
async fn extra_functions() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let maps = "map_concat(map(['a', 'b'], [1, 2]), map(['b', 'c'], [3, 4]))";
    let j = |q: &str| format!(r#"SELECT {q} FROM (VALUES ('{{"a": {{"b": 2}}, "s": "x"}}')) v(j)"#);
    let x = |q: &str| format!("SELECT {q} FROM (VALUES (1), (2)) v(x) ORDER BY x");
    let cases = [
        (format!("SELECT {maps}['b'] * 10 + cardinality({maps})"), "33"),
        ("SELECT any_value(x) FROM (VALUES (5), (5)) v(x)".into(), "5"),
        (x("CASE WHEN x IN (SELECT 1) THEN 'one' ELSE 'other' END"), "one,other"),
        (x("CASE WHEN x NOT IN (SELECT 2) THEN 'a' ELSE 'b' END"), "a,b"),
        ("SELECT array_has(l, 1) FROM (SELECT CAST(NULL AS INT[]) AS l)".into(), "NULL"),
        (j("j -> 'a'"), r#"{"b": 2}"#), // the value's own text
        (j("j ->> 's'"), "x"),
        (j("(j -> 'a') ->> 'b'"), "2"),
        ("SELECT '[10, 20]' ->> 1".into(), "20"),
    ];
    for (q, want) in cases {
        let batches = query(&store, &catalog, &q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
        let first = |b: &arrow_array::RecordBatch| cast(b.column(0), &DataType::Utf8).unwrap();
        let got: Vec<String> = batches
            .iter()
            .map(first)
            .flat_map(|c| {
                c.as_string::<i32>().iter().map(|v| v.unwrap_or("NULL").to_owned()).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(got.join(","), want, "{q}");
    }
}
