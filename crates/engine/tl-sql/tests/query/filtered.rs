use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use futures::{Stream, TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Error, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, View};

fn mask(query: &str) -> SqlSpec {
    SqlSpec {
        query: query.into(),
        incremental: true,
        computed_filter: false,
        mask: true,
        aligned: false,
        columns: vec![vec!["x".into(), "y".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

fn fields() -> Schema {
    vec![Field::new("x", TypeSpec::Int), Field::new("y", TypeSpec::Int)]
}

fn source() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(vec![0, 4, 1, 2, 0, 3, 4])) as ArrayRef),
        ("y", Arc::new(Int64Array::from(vec![6, 7, 8, 7, 9, 9, 7]))),
    ])
    .unwrap()
}

fn input() -> Vec<(Schema, impl Stream<Item = Result<RecordBatch>>)> {
    let source = source();
    let pages = [source.slice(0, 2), source.slice(2, 0), source.slice(2, 3), source.slice(5, 2)];
    vec![(fields(), stream::iter(pages.map(Ok)))]
}

#[tokio::test]
async fn filtered_ordinals_keep_duplicate_occurrences_across_pages() -> Result<()> {
    let db = DataFusion::new(8 << 20, 2)?;
    for (query, expected) in [
        (r#"SELECT y FROM "$in0" WHERE x > 1"#, vec!["y"]),
        (r#"SELECT p.y AS v FROM "$in0" AS p WHERE p.x > 1"#, vec!["v"]),
        (r#"SELECT * FROM "$in0" WHERE x > 1"#, vec!["x", "y"]),
        (r#"SELECT p.* FROM "$in0" p WHERE p.x > 1"#, vec!["x", "y"]),
        (r#"SELECT p.* FROM "$in0" p(one,two) WHERE p.one > 1"#, vec!["one", "two"]),
        (r#"SELECT y AS __tl_position FROM "$in0" WHERE x > 1"#, vec!["__tl_position"]),
    ] {
        let spec = mask(query);
        let mut pages = db.filtered(&spec, input())?;
        let mut names = expected.clone();
        names.push("__tl_position");
        assert_eq!(
            pages.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
            names,
            "{query}"
        );
        let mut values = vec![vec![]; names.len()];
        while let Some(page) = pages.try_next().await? {
            assert_eq!(page.num_columns(), names.len());
            for (out, col) in values.iter_mut().zip(page.columns()) {
                assert_eq!(col.null_count(), 0);
                out.extend_from_slice(col.as_any().downcast_ref::<Int64Array>().unwrap().values());
            }
        }
        assert_eq!(values.pop().unwrap(), [1, 3, 5, 6], "wrong input ordinal for {query}");
        assert_eq!(values.pop().unwrap(), [7, 7, 9, 7], "{query}");
        if expected.len() == 2 {
            assert_eq!(values[0], [4, 2, 3, 4]);
        }
        let plain = db.view(&spec, input())?;
        assert_eq!(plain.schema().fields.len(), expected.len(), "ordinary view leaked a field");
    }
    Ok(())
}

#[tokio::test]
async fn private_position_is_inaccessible_and_filter_mode_is_explicit() -> Result<()> {
    let db = DataFusion::new(8 << 20, 2)?;
    for query in [
        r#"SELECT __tl_position FROM "$in0" WHERE x > 1"#,
        r#"SELECT p.y FROM "$in0" p WHERE p.__tl_position = 2"#,
    ] {
        assert!(db.filtered(&mask(query), input()).is_err(), "private column visible");
    }
    let mut plain = mask(r#"SELECT y FROM "$in0" WHERE x > 1"#);
    plain.mask = false;
    assert!(db.filtered(&plain, input()).is_err(), "accepted non-mask filter");
    Ok(())
}

#[tokio::test]
async fn empty_and_failed_filtered_streams() -> Result<()> {
    let db = DataFusion::new(8 << 20, 2)?;
    let spec = mask(r#"SELECT y FROM "$in0" WHERE x > 40"#);
    let mut pages = db.filtered(&spec, input())?;
    assert_eq!(pages.schema().field(1).name(), "__tl_position");
    while let Some(page) = pages.try_next().await? {
        assert_eq!(page.num_rows(), 0);
    }
    let failing = stream::iter([Ok(source()), Err(Error::PlanStale)]);
    let result = db.filtered(&spec, vec![(fields(), failing)])?.try_collect::<Vec<_>>().await;
    assert!(matches!(result, Err(Error::PlanStale)));
    Ok(())
}
