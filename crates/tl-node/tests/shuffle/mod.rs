//! A two-worker hash shuffle must return exactly what one worker returns
//! for every column type that can cross the exchange.
use super::*;
use arrow_array::{ArrayRef, Float64Array, ListArray, StringArray, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use std::sync::Arc;
use tl_graph::{Field, TypeSpec as Ty};
use tl_sql::{DataFusion, Engine, PreparedQuery};

fn nullable(ty: Ty) -> Ty {
    Ty::Nullable(Box::new(ty))
}

fn left_fields() -> Vec<Field> {
    vec![Field::new("_pos", Ty::Int), Field::new("k", Ty::Int), Field::new("a", Ty::Str)]
}

fn right_fields() -> Vec<Field> {
    let record = Ty::Record("R".into(), vec![Field::new("q", Ty::Int), Field::new("t", nullable(Ty::Str))]);
    vec![
        Field::new("_pos", Ty::Int),
        Field::new("k", Ty::Int),
        Field::new("s", nullable(Ty::Str)),
        Field::new("f", nullable(Ty::Float)),
        Field::new("xs", Ty::List(Box::new(Ty::Str))),
        Field::new("rec", record),
    ]
}

fn left(start: i64, keys: &[i64]) -> RecordBatch {
    let schema = tl_sql::arrow_schema(&left_fields()).unwrap();
    let names = keys.iter().map(|k| format!("left-{k}-{}", "x".repeat(*k as usize))).collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(start..start + keys.len() as i64)),
        Arc::new(Int64Array::from(keys.to_vec())),
        Arc::new(StringArray::from(names)),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

fn right(start: i64, keys: &[i64]) -> RecordBatch {
    let schema = tl_sql::arrow_schema(&right_fields()).unwrap();
    let rows = keys.len() as i64;
    let positions = start..start + rows;
    let text = |p: i64| (p % 3 != 0).then(|| format!("right-{p}"));
    let DataType::List(item) = schema.field(4).data_type() else { panic!("list") };
    let lengths = positions.clone().map(|p| (p % 3) as usize).collect::<Vec<_>>();
    let items =
        positions.clone().flat_map(|p| (0..p % 3).map(move |i| format!("{p}.{i}"))).collect::<Vec<_>>();
    let list = ListArray::new(
        item.clone(),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(StringArray::from(items)),
        None,
    );
    let DataType::Struct(children) = schema.field(5).data_type() else { panic!("record") };
    let record = StructArray::new(
        children.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(positions.clone().map(|p| p * 10))),
            Arc::new(StringArray::from(
                positions.clone().map(|p| (p % 2 == 0).then(|| format!("t{p}"))).collect::<Vec<_>>(),
            )),
        ],
        None,
    );
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(positions.clone())),
        Arc::new(Int64Array::from(keys.to_vec())),
        Arc::new(StringArray::from(positions.clone().map(text).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(
            positions.map(|p| (p % 4 != 1).then_some(p as f64 / 2.0)).collect::<Vec<_>>(),
        )),
        Arc::new(list),
        Arc::new(record),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

fn views() -> Vec<CatalogView> {
    vec![CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([
            ("l".into(), ("left".into(), left_fields().into())),
            ("r".into(), ("right".into(), right_fields().into())),
        ]),
    }]
}

fn request(sql: &str) -> serde_json::Value {
    serde_json::json!({"statement": sql, "parameters": {"positional": [], "named": {}}})
}

async fn run(sql: &str, tables: Map<Hash, Vec<RecordBatch>>) -> Result<Vec<RecordBatch>> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let buckets = Buckets(tables);
    let rows = engine
        .query(serde_json::from_value(request(sql)).map_err(runtime)?, &views(), move |scan| {
            buckets.scan(scan)
        })
        .await?;
    rows.try_collect().await
}

fn split(pages: &[RecordBatch], first: bool) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let mut split = Split::new(1, first);
    for page in pages {
        split.push(page)?;
    }
    let (local, body) = split.finish(&pages[0].schema())?;
    Ok((local, decode(body)?))
}

fn by_position(rows: &RecordBatch) -> RecordBatch {
    let position = |i: usize| rows.column(i).as_any().downcast_ref::<Int64Array>().unwrap().clone();
    let (left, right) = (position(0), position(2));
    let mut order = (0..rows.num_rows() as u32).collect::<Vec<_>>();
    order.sort_by_key(|&i| {
        (left.value(i as usize), right.is_valid(i as usize).then(|| right.value(i as usize)))
    });
    take_record_batch(rows, &UInt32Array::from(order)).unwrap()
}

#[tokio::test]
async fn variable_width_and_nullable_right_columns_shuffle_like_one_worker() -> Result<()> {
    let l = vec![left(0, &[1, 2, 3, 4, 5, 6, 7, 8]), left(8, &[2, 9, 11, 1])];
    let r = vec![right(0, &[2, 3, 3, 5, 9]), right(5, &[8, 1, 2, 2, 12, 13])];
    // The left root sorts first, so its worker leads the output stream.
    let (l_kept, l_sent) = split(&l, true)?;
    let (r_kept, r_sent) = split(&r, false)?;
    assert!(!l_kept.is_empty() && !l_sent.is_empty() && !r_kept.is_empty() && !r_sent.is_empty());
    for join in ["JOIN", "LEFT JOIN"] {
        for residual in ["", " AND r.s IS NOT NULL"] {
            let sql = format!(
                "SELECT l._pos AS lp, l.a, r._pos AS rp, r.s, r.f, r.xs, r.rec \
                 FROM l {join} r ON l.k = r.k{residual}"
            );
            let parsed = PreparedQuery::parse(&serde_json::from_value(request(&sql)).map_err(runtime)?)?;
            let (_, keys) = parsed.partition_root(&views()).expect("distributed join");
            assert_eq!(keys, Map::from([("left".into(), 1), ("right".into(), 1)]), "{sql}");
            let whole =
                run(&sql, Map::from([("left".into(), l.clone()), ("right".into(), r.clone())])).await?;
            let mut shuffled =
                run(&sql, Map::from([("left".into(), l_kept.clone()), ("right".into(), r_sent.clone())]))
                    .await?;
            shuffled.extend(
                run(&sql, Map::from([("left".into(), l_sent.clone()), ("right".into(), r_kept.clone())]))
                    .await?,
            );
            let schema = whole[0].schema();
            let whole = concat_batches(&schema, &whole).unwrap();
            let shuffled = concat_batches(&schema, &shuffled).unwrap();
            assert!(whole.num_rows() > 0, "{sql}");
            // Hash buckets regroup rows, so compare in (left, right)
            // position order: every value, NULL and duplicate must match.
            assert_eq!(by_position(&shuffled), by_position(&whole), "{sql}");
        }
    }
    Ok(())
}

#[test]
fn empty_buckets_mismatched_pages_and_oversized_buckets_fail_explicitly() -> Result<()> {
    // Every key stays local: the opposite worker decodes a schema-only stream.
    let page = left(0, &[1, 2, 3, 4, 5, 6, 7, 8]);
    let keys = page.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let stay = keys.values().iter().map(|k| (*k as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 63 == 0);
    let kept = stay.clone().filter(|s| *s).count();
    let (local, remote) = split(std::slice::from_ref(&page), true)?;
    assert_eq!(local.iter().map(RecordBatch::num_rows).sum::<usize>(), kept);
    assert_eq!(remote.iter().map(RecordBatch::num_rows).sum::<usize>(), 8 - kept);
    let (_, none) = split(&[page.slice(0, 0)], true)?;
    assert!(none.is_empty());
    // A page with a different schema must not be encoded under the first.
    let mut mixed = Split::new(1, true);
    mixed.push(&page)?;
    let other = RecordBatch::try_from_iter([
        ("_pos", Arc::new(Int64Array::from(vec![0i64; 8])) as ArrayRef),
        ("k", page.column(1).clone()),
    ])
    .unwrap();
    assert!(mixed.push(&other).is_err());
    // A decoded variable-width bucket above the budget asks the owner to
    // evaluate the statement on one node instead.
    let wide = "x".repeat(BUDGET / 4);
    let names = StringArray::from(vec![wide.as_str(); 8]);
    let schema = page.schema();
    let big =
        RecordBatch::try_new(schema, vec![page.column(0).clone(), page.column(1).clone(), Arc::new(names)])
            .unwrap();
    for first in [true, false] {
        let mut split = Split::new(1, first);
        assert!(matches!(split.push(&big), Err(Error::PlanStale)));
    }
    let nulls = Int64Array::new(vec![1i64, 2].into(), Some(NullBuffer::from(vec![true, false])));
    let keyed = RecordBatch::try_from_iter([
        ("_pos", page.column(0).slice(0, 2)),
        ("k", Arc::new(nulls) as ArrayRef),
    ])
    .unwrap();
    assert!(Split::new(1, true).push(&keyed).is_err());
    Ok(())
}
