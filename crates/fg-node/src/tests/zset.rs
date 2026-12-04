use super::*;
use crate::engine::{Event, Sink};
use crate::spill::Spill;
use crate::stored::ViewDriver;
use crate::view::View;
use fg_model::ids::{FileId, GenId, PosRange, TableId};
use fg_model::wire::Msg;
use fg_store::objstore::Store;

/// A driver of the view `sql` over the live table `t` (`_id`, `g`, `x`), its sink, the rows and
/// marks it sends on, the coordinator's end of its publish stream, and the store under them.
async fn driver(
    sql: &str,
) -> (ViewDriver, Sink, tokio::sync::mpsc::Receiver<Msg>, fg_link::Link, fg_testkit::TempStore) {
    let (node, coordinator) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = crate::upload::Outbox::new(crate::upload::Window::new(1 << 20), 1..99);
    let p = crate::publish::Publisher::new(GenId(1), TableId(2), node.open("publish").await.unwrap(), outbox);
    let s = fg_testkit::TempStore::default();
    let store = || Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let t = arrow_array::record_batch!(("_id", Utf8, ["a"]), ("g", Utf8, ["g"]), ("x", Int64, [1])).unwrap();
    let t = weighted(&t.project(&[0, 1, 2]).unwrap(), &[1]).unwrap();
    let schema = Arc::new(Schema::new(
        [t.schema().fields().to_vec(), vec![Arc::new(Field::new("_pos", pos_type(), true))]].concat(),
    ));
    let spill = Spill { store: store(), dir: "spill".into(), budget: 1 };
    let view = View::new(session(), sql, vec![("t".into(), schema)], 7, &spill).await.unwrap();
    let (out, down) = tokio::sync::mpsc::channel(8);
    let sink = Sink::new(store(), p, out, std::time::Duration::from_secs(3600));
    (ViewDriver::new(view, vec![TableId(1)], &spill, None), sink, down, coordinator, s)
}

/// Edge rows `_id`, `g`, `x`, `__fg_weight`, `_pos` of `t`, each +1.
fn rows(rows: &[(&str, &[i64])]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(arrow_array::StringArray::from_iter_values(rows.iter().map(|r| r.0)));
    let g: ArrayRef = Arc::new(arrow_array::StringArray::from_iter_values(rows.iter().map(|_| "g")));
    let x: ArrayRef = Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|_| 1)));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&rows.iter().map(|r| Pos(r.1.to_vec())).collect::<Vec<_>>()));
    let b = RecordBatch::try_from_iter([("_id", ids), ("g", g), ("x", x), ("_pos", pos)]).unwrap();
    weighted(&b, &vec![1; rows.len()]).unwrap()
}

#[tokio::test]
async fn arm_void_resolves_to_addresses() {
    let sql = "SELECT _id, x FROM t UNION ALL SELECT concat(_id, '+') AS _id, x FROM t";
    let (mut d, mut sink, mut down, coordinator, _s) = driver(sql).await;
    let batch = rows(&[("a", &[0]), ("b", &[1]), ("c", &[2])]);
    d.on(Event { table: TableId(1), msg: Msg::Rows { batch, file: FileId(16) } }, &mut sink).await.unwrap();
    let Some(Msg::Rows { file: written, .. }) = down.recv().await else { panic!("no rows") };
    // The input's void of b ([1]) is the arm voids "prefix [1], last element k" for each arm k.
    let void = vec![PosRange { lo: Pos(vec![1]), hi: Some(Pos(vec![2])) }];
    let ids = Arc::new(arrow_array::StringArray::from(vec!["b", "b+", "c"])) as ArrayRef;
    let placed = [(ids, vec![Pos(vec![1, 0]), Pos(vec![1, 1]), Pos(vec![2, 0])])];
    assert_eq!(voided(&placed, &void, true).unwrap().len(), 2, "b and b+, not c");
    d.on(Event { table: TableId(1), msg: Msg::Void(void.clone()) }, &mut sink).await.unwrap();
    assert_eq!(down.recv().await, Some(Msg::Void(void.clone())), "the void goes on downstream");
    sink.publish(fg_model::wire::Round::Now).await.unwrap();
    let link = coordinator.accept().await.unwrap();
    let part = loop {
        if let Some(Msg::Part(p)) = link.recv().await.unwrap() {
            break *p;
        }
    };
    let voids: Vec<_> = part.voids.into_iter().map(|(f, mut rows)| (f, (rows.sort(), rows).1)).collect();
    assert_eq!(voids, vec![(written, vec![2, 3])], "b at [1, 0] and b+ at [1, 1]");
    // A set-based view's rows take no input position: a void must carry the old rows.
    let (mut d, mut sink, ..) = driver("SELECT g AS _id, COUNT(*) AS n FROM t GROUP BY g").await;
    assert!(d.on(Event { table: TableId(1), msg: Msg::Void(void) }, &mut sink).await.is_err());
}

#[tokio::test]
async fn a_long_follow_spills_the_positions_of_its_rows() {
    let (mut d, mut sink, mut down, ..) = driver("SELECT _id, x FROM t").await;
    for i in 0..40 {
        let batch = rows(&[(&format!("k{i}"), &[i])]);
        d.on(Event { table: TableId(1), msg: Msg::Rows { batch, file: FileId(16) } }, &mut sink)
            .await
            .unwrap();
        assert!(matches!(down.recv().await, Some(Msg::Rows { .. })));
    }
    let held = d.written.held();
    assert!(held <= 1, "{held} rows' positions in memory, over a spill budget of 1 byte");
    let void = vec![PosRange { lo: Pos(vec![3]), hi: Some(Pos(vec![5])) }];
    assert_eq!(d.voided(&void, false).await.unwrap().len(), 2, "k3 and k4, spilled, are still found");
}

#[test]
fn join_state_by_name_fills_missing_nullable_columns() {
    let target = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, true),
        Field::new("__fg_h", DataType::FixedSizeBinary(16), true),
    ]));
    let batch = arrow_array::record_batch!(("_id", Utf8, ["a", "b"])).unwrap();
    let aligned = crate::spill::by_name(&target, &batch).unwrap();
    assert_eq!(aligned.num_rows(), 2);
    assert_eq!(aligned.column(1).null_count(), 2, "missing nullable column filled with nulls");
    let strict = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, true),
        Field::new("req", DataType::Int64, false),
    ]));
    assert!(crate::spill::by_name(&strict, &batch).is_err(), "missing non-nullable column still errors");
}

#[tokio::test]
async fn typed_split_lazy_view_builds_with_null_columns() {
    use crate::finite::{LazyView, Pending};
    let (node, _coord) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = crate::upload::Outbox::new(crate::upload::Window::new(1 << 20), 1..99);
    let p = crate::publish::Publisher::new(GenId(1), TableId(2), node.open("publish").await.unwrap(), outbox);
    let s = fg_testkit::TempStore::default();
    let store = || Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let spill = Spill { store: store(), dir: "spill".into(), budget: 1 << 20 };
    let (out, mut down) = tokio::sync::mpsc::channel(8);
    let mut sink = Sink::new(store(), p, out, std::time::Duration::from_secs(3600));
    let pending = Pending {
        ctx: session(),
        sql: "SELECT * FROM t WHERE __fg_type = 'ModelCheckpoint'".into(),
        live: vec![("t".into(), None)],
        block: 1,
        spill,
        held: (vec![], 0),
        own: None,
        finite: None,
        incr: None,
    };
    let mut lv = LazyView { tables: vec![TableId(1)], pending: Some(pending), built: None, writes: None };
    let batch = RecordBatch::try_from_iter([
        ("_id", Arc::new(arrow_array::StringArray::from(vec!["e1", "c1"])) as ArrayRef),
        (
            "__fg_type",
            Arc::new(arrow_array::StringArray::from(vec!["EpochMetric", "ModelCheckpoint"])) as ArrayRef,
        ),
        ("extra", arrow_array::new_null_array(&DataType::Null, 2)),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1])])) as ArrayRef),
    ])
    .unwrap();
    let batch = weighted(&batch, &[1, 1]).unwrap();
    lv.on(Event { table: TableId(1), msg: Msg::Rows { batch, file: FileId(1) } }, &mut sink).await.unwrap();
    assert!(lv.built.is_some(), "typed split view builds immediately even with Null columns");
    let Some(Msg::Rows { batch, .. }) = down.try_recv().ok() else { panic!("expected filtered batch") };
    assert_eq!(batch.num_rows(), 1, "only ModelCheckpoint row passes filter");
    assert_eq!(batch.column_by_name("_id").unwrap().as_string::<i32>().value(0), "c1");
}
