use super::*;
use crate::cell::Cell;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::ids::{GenId, JobId};
use fg_model::wire::{Mark, Work};
use fg_store::catalog::Catalog;
use std::sync::Arc;

fn rows(ids: &[&str], pos: &[i64]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| Pos(vec![*p])).collect::<Vec<_>>()));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(pos_values(pos.as_ref())));
    RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("x", x)]).unwrap()
}

fn pos_values(pos: &dyn arrow_array::Array) -> Vec<i64> {
    Pos::from_arrow(pos.as_list::<i32>()).unwrap().into_iter().map(|p| p.0[0]).collect()
}

#[tokio::test]
async fn feed_reads_committed_then_live_dropping_at_or_below_cursor() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    let f =
        fg_store::tables::write_fragment(&store, t, FileId(16), &rows(&["a", "b"], &[1, 2])).await.unwrap();
    let change = fg_store::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
    fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
    let v = catalog.head(t).await.unwrap().unwrap();
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let ir = LeaseIr { graph: GraphSpec::default(), run: vec![], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), t, Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![("t".into(), t, Some(v))];
    lease.state.files = catalog.files(t, v).await.unwrap();
    let column = crate::engine::tests::column(Stage::new("y", op, vec!["x".into()]), vec![], store.clone());
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Cell::new(t, vec![column], None))];
    let (live, input) = mpsc::channel(8);
    let mut events = feed(store, &lease, &drivers, input).unwrap();
    // Live rows at positions 2 (read already, committed) and 3 race the committed read.
    live.send(Msg::Rows { batch: rows(&["b", "c"], &[2, 3]), file: FileId(17) }).await.unwrap();
    live.send(Msg::Mark(Mark::End)).await.unwrap();
    drop(live);
    let mut seen = vec![];
    while let Some(ev) = events.recv().await {
        let ev = ev.unwrap();
        assert_eq!(ev.table, t);
        match ev.msg {
            Msg::Rows { batch, file } => {
                assert!(batch.column_by_name(crate::cell::ADDR).is_some() || file == FileId(17));
                seen.extend(
                    pos_values(batch.column_by_name("_pos").unwrap().as_ref())
                        .into_iter()
                        .map(|p| (p, file.0)),
                );
            }
            msg => assert_eq!(msg, Msg::Mark(Mark::End)),
        }
    }
    assert_eq!(seen, [(1, 16), (2, 16), (3, 17)], "no position is read twice across the switch");
}

#[test]
fn stages_follow_what_they_read() {
    let op = |n: &str| OpSpec::new(n, Key([n.as_bytes()[0]; 16]), "t", n);
    let mut g = GraphSpec::default();
    g.column("t", "z", &op("g"), &["y"]);
    g.column("t", "y", &op("f"), &["x"]);
    let run = vec![
        Name::Column { table: "t".into(), column: "z".into() },
        Name::Column { table: "t".into(), column: "y".into() },
    ];
    let ir = LeaseIr { graph: g, run, read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    lease.state.keeps = vec![(op("f").op_key, vec![Key([9; 16])])];
    let stages = stages(&lease, &ir).unwrap();
    let names: Vec<&str> = stages.iter().map(|s| s.column.as_str()).collect();
    assert_eq!(names, ["y", "z"], "z reads y");
    assert_eq!(stages[0].keys, [op("f").op_key, Key([9; 16])], "kept keys are accepted");
}
