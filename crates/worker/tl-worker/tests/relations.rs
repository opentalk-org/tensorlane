//! What a unit reads besides its rows: why they failed before, and where they come from.
mod support;

use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use support::{Numbers, by_row, compute, config, fixture, ints, node, soon, sql, table, target, unit, write};
use tl_core::{Result, runtime};
use tl_graph::{ComputeShape, InputRef, OpKind, PersistMode, Runtime};
use tl_sql::RowProvenance;
use tl_types::{RetryMap, RowFilter};
use tl_worker::{InputProvenance, RowIdentities, Worker};

#[tokio::test]
async fn a_predicate_chooses_among_all_failed_rows() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..50).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let next = Numbers::new(move |x| {
        log.lock().unwrap().push(x);
        Ok(vec![x + 1])
    });
    fixture.stages.add("next", move || {
        let mut spec = by_row(compute("next", "numbers", ComputeShape::Map1To1, Runtime::Rust), 40);
        spec.inputs.insert(target("numbers"), table(&root, 10..50));
        spec.operator = next.operator();
        let failed = |text: &str| (format!("id of {text}"), text.to_owned());
        spec.work.row_filter = RowFilter::Map(Box::new(RetryMap {
            job: "earlier".into(),
            predicate: "message = 'busy' AND job = 'earlier'".into(),
            columns: Default::default(),
            failures: [(2, failed("busy")), (3, failed("broken")), (30, failed("busy"))].into(),
        }));
        spec
    });
    // Rows 12, 13 and 40 of the table failed before. Without a selection the predicate sees all of them.
    for (selected, expected) in [(None, vec![12, 40]), (Some(vec![13, 40]), vec![40])] {
        let mut retry = unit("run", "next", PersistMode::Stored);
        retry.selected_parents = selected;
        let receipt = soon(fixture.worker.execute_unit(retry)).await.unwrap();
        assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), expected);
        assert_eq!(fixture.read(&receipt).await, expected.iter().map(|x| x + 1).collect::<Vec<_>>());
        let rows: Vec<_> = receipt.parent_offsets.iter().map(|offset| offset.parent_row as i64).collect();
        assert_eq!(rows, expected);
    }
}

#[derive(Debug)]
struct Named;

impl RowIdentities for Named {
    fn page(&self, rows: Range<u64>) -> Result<RecordBatch> {
        let ids: ArrayRef =
            Arc::new(StringArray::from_iter_values(rows.clone().map(|row| format!("r{row}"))));
        let positions = ints(rows.map(|row| row as i64));
        RecordBatch::try_from_iter([("_pos", positions), ("_id", ids)]).map_err(runtime)
    }
}

#[tokio::test]
async fn a_query_reads_where_its_rows_come_from() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 100..120).await;
    for (name, known) in [("known", true), ("unknown", false)] {
        let root = root.clone();
        fixture.stages.add(name, move || {
            let query =
                "SELECT value * 1000 + _pos AS value FROM \"$in0\" WHERE _source = 'b' AND _id <> 'r8'";
            let mut op = sql(name, query, true, "value");
            let OpKind::Sql(spec) = &mut op.kind else { unreachable!() };
            (spec.mask, spec.computed_filter) = (false, true);
            spec.system_inputs.insert("$in0".into());
            let mut spec = by_row(op, 6);
            let mut input = table(&root, 4..10);
            let writers = vec![(7, "a".into(), None, None), (20, "b".into(), None, None)];
            let rows = Arc::new(RowProvenance { writers, parents: None });
            input.provenance = known.then(|| InputProvenance { identities: Arc::new(Named), rows });
            spec.inputs.insert(target("numbers"), input);
            spec
        });
    }
    let kept = soon(fixture.worker.execute_unit(unit("run", "known", PersistMode::Stored))).await.unwrap();
    assert_eq!(fixture.read(&kept).await, [107_007, 109_009]);
    let lengths: Vec<_> = kept.parent_offsets.iter().map(|o| (o.parent_row, o.child_len)).collect();
    assert_eq!(lengths, [(4, 0), (5, 0), (6, 0), (7, 1), (8, 0), (9, 1)]);
    let error = soon(fixture.worker.execute_unit(unit("run", "unknown", PersistMode::Stored))).await;
    assert!(error.unwrap_err().to_string().contains("identity"));
}

#[tokio::test]
async fn rows_of_a_join_cannot_be_selected() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..4).await;
    fixture.stages.add("join", move || {
        let mut op =
            sql("join", "SELECT a.value FROM \"$in0\" a JOIN \"$in1\" b USING (value)", true, "value");
        let OpKind::Sql(spec) = &mut op.kind else { unreachable!() };
        spec.columns.push(vec!["value".into()]);
        let row = InputRef { node: node("others"), ..Default::default() };
        op.inputs.extend([("$in1.0".into(), row.at(0)), ("$in1".into(), row)]);
        let mut spec = by_row(op, 4);
        for name in ["numbers", "others"] {
            spec.inputs.insert(target(name), table(&root, 0..4));
        }
        spec
    });
    let mut some = unit("run", "join", PersistMode::Stored);
    some.selected_parents = Some(vec![1]);
    let error = soon(fixture.worker.execute_unit(some)).await.unwrap_err();
    assert!(error.to_string().contains("one input"), "{error}");
}

#[tokio::test]
async fn an_aligned_query_computes_only_the_selected_rows() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 100..120).await;
    fixture.stages.add("twice", move || {
        let mut op = sql("twice", "SELECT value * 2 AS value FROM \"$in0\"", false, "value");
        let OpKind::Sql(spec) = &mut op.kind else { unreachable!() };
        spec.aligned = true;
        let mut spec = by_row(op, 6);
        spec.inputs.insert(target("numbers"), table(&root, 4..10));
        spec
    });
    let mut some = unit("run", "twice", PersistMode::Stored);
    some.selected_parents = Some(vec![5, 8]);
    let receipt = soon(fixture.worker.execute_unit(some)).await.unwrap();
    assert_eq!(fixture.read(&receipt).await, [210, 216]);
    let rows: Vec<_> = receipt.parent_offsets.iter().map(|o| (o.parent_row, o.child_len)).collect();
    assert_eq!(rows, [(5, 1), (8, 1)]);
}
