//! Regression: workers, inline literals and SQL once disagreed on tensor
//! element nullability (FixedSizeList concat failed) and on the bare
//! `tensor` layout (List<f64> versus an opaque binary). One layout now.
use arrow_array::new_null_array;
use arrow_schema::DataType;
use tl_graph::{Field, TypeSpec};

fn tensor(args: &[&str]) -> TypeSpec {
    TypeSpec::Nullable(Box::new(TypeSpec::Tensor(args.iter().map(|a| (*a).to_owned()).collect())))
}

#[test]
fn workers_literals_and_sql_share_one_tensor_layout() {
    for (args, expected) in [
        (&[][..], "List(non-null Float64)"),
        (&["f32"][..], "Struct"),
        (&["f32", "2", "2"][..], "FixedSizeList(4 x non-null Float32)"),
        (&["i64", "3"][..], "FixedSizeList(3 x non-null Int64)"),
    ] {
        let schema = vec![Field::new("t", tensor(args))];
        let worker = tl_exec::worker_fields(&schema).unwrap()[0].data_type().clone();
        let sql = tl_sql::arrow_schema(&schema).unwrap().field(0).data_type().clone();
        let literal = tl_columns::literal_pages(&schema, &[vec!["null".to_owned()]]).next().unwrap().unwrap();
        let stored = literal.column(0);
        assert_eq!(worker, sql, "{args:?}");
        assert_eq!(&worker, stored.data_type(), "{args:?}");
        assert!(
            format!("{worker:?}").starts_with(expected) || format!("{worker}").starts_with(expected),
            "{worker}"
        );
        if let DataType::FixedSizeList(item, _) | DataType::List(item) = &worker {
            assert!(!item.is_nullable(), "tensor elements are never null: {args:?}");
        }
        // The loop concatenation that failed: literal rows followed by worker rows.
        let produced = new_null_array(&worker, 2);
        let joined = arrow_select::concat::concat(&[stored.as_ref(), produced.as_ref()]).unwrap();
        assert_eq!(joined.len(), 3);
    }
    assert!(tl_graph::tensor_layout(&["f32".into(), "0".into()]).is_none());
    assert!(tl_graph::tensor_layout(&["c64".into()]).is_none());
}
