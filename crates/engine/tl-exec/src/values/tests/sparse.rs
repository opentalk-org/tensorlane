//! Pages that end with failed rows, and index entries that no longer fit.
use crate::values::{
    Reuse,
    bundle::Shape,
    tests::{Index, Kept, Repeat, Skips, bundle::expansion, job, operation, page, ready, run},
};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;
use tl_core::{Error, Result};
use tl_graph::{OpKind, OutputDelivery};
use tl_types::{
    ValueMode::{Force, Off},
    ValuePolicy,
};

#[test]
fn a_sink_that_keeps_nothing_gets_no_gaps() -> Result<()> {
    // Regression: the rows were already out, at places that ignored the
    // failed one, and the gap still made the page look recovered.
    let (op, index) = (operation(), Index::default());
    run(&op, &index, &["v"], &mut Repeat::default())?;
    let binding = crate::invocation::Binding::new(&op)?;
    for (room, gaps) in [(0, vec![]), (usize::MAX, vec![1])] {
        let mut kept = Kept { room, ..Default::default() };
        let args = page(&["a", "bad", "v", "b"]);
        let result = ready(job(&op, &Arc::default()).run(&binding, args, &mut Skips, &mut kept, &index, 0));
        assert!(matches!(result, Err(Error::Call(_))));
        assert_eq!(kept.gaps.iter().map(|(row, _)| *row).collect::<Vec<_>>(), gaps, "room={room}");
    }
    Ok(())
}

#[test]
fn an_answer_repeated_in_a_later_part_is_kept() -> Result<()> {
    // Regression: the second part of the keys stored a note that this value
    // has no answer over the answer that the first part had stored.
    let (op, index) = (operation(), Index::default());
    let marks = ["new".into(), "".into()];
    let mut reuse = Reuse::new(ValuePolicy { probe: Off, fill: Force }, &op, "op")?.answering(&marks);
    let (x, y) = ("x".repeat(600 << 10), "y".repeat(600 << 10));
    let args = page(&["a", &x, &y, "a"]);
    let key = {
        let keys = crate::values::keys::dedup(&[args["pos:0"].column(0)], 1, crate::values::KEY_BYTES)?;
        keys.unique[0].clone()
    };
    let column: ArrayRef = Arc::new(StringArray::from(vec!["aa"]));
    let answer = RecordBatch::try_from_iter([("out", column)]).unwrap();
    reuse.computed.insert(key.clone(), answer.clone());
    let repeated = reuse.repeated(&args);
    assert!(repeated.is_some());
    ready(reuse.commit(repeated, 4, &index))?;
    let stored = index.0.lock().unwrap();
    assert_eq!(stored.len(), 3);
    let kept = stored.iter().find(|((_, k), _)| *k == key).map(|(_, batch)| batch);
    assert_eq!(kept, Some(&answer));
    assert!(reuse.computed.is_empty());
    Ok(())
}

/// Every entry of the index replaced by `value`.
fn corrupt(index: &Index, value: &RecordBatch) {
    index.0.lock().unwrap().values_mut().for_each(|batch| *batch = value.clone());
}

#[test]
fn a_hit_with_another_layout_is_a_miss() -> Result<()> {
    let op = operation();
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let text = |values: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    for wrong in [
        RecordBatch::try_from_iter([("out", ints)]).unwrap(),
        RecordBatch::try_from_iter([("other", text(vec![Some("x")]))]).unwrap(),
        RecordBatch::try_from_iter_with_nullable([("out", text(vec![None]), true)]).unwrap(),
        RecordBatch::try_from_iter([("out", text(vec![Some("x"), Some("y")]))]).unwrap(),
    ] {
        let index = Index::default();
        run(&op, &index, &["a", "b"], &mut Repeat::default())?;
        corrupt(&index, &wrong);
        let mut worker = Repeat::default();
        assert_eq!(run(&op, &index, &["a", "b"], &mut worker)?, ["aa", "bb"]);
        assert_eq!(worker.calls, ["a", "b"], "{wrong:?}");
    }
    Ok(())
}

#[test]
fn a_bundle_must_follow_the_rules_of_its_output() -> Result<()> {
    let ints = |name: &str, values: Vec<i64>| -> RecordBatch {
        RecordBatch::try_from_iter([(name, Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
    };
    let a = |values| (Some("0".to_owned()), ints("a", values));
    let b = |values| (Some("1".to_owned()), ints("b", values));
    // Frames, and whether independent lists or aligned ones can emit them.
    let cases = [
        (vec![a(vec![1]), b(vec![2])], [true, true]),
        (vec![a(vec![1]), b(vec![2]), a(vec![3]), b(vec![4])], [true, true]),
        (vec![a(vec![]), b(vec![])], [true, true]),
        (vec![a(vec![1, 2]), b(vec![3])], [true, false]),
        (vec![a(vec![1])], [false, false]),
        (vec![a(vec![1]), b(vec![2]), a(vec![])], [false, false]),
        (vec![a(vec![]), a(vec![]), b(vec![])], [false, false]),
    ];
    for (i, delivery) in [OutputDelivery::Independent, OutputDelivery::Iterator].into_iter().enumerate() {
        let mut op = expansion();
        let OpKind::Compute { call, .. } = &mut op.kind else { unreachable!() };
        call.output = delivery;
        let reuse = Reuse::new(ValuePolicy { probe: Force, fill: Force }, &op, "op")?;
        let Shape::Bundle(ports) = &reuse.shape else { panic!("an expansion has bundles") };
        for (n, (frames, accepted)) in cases.iter().enumerate() {
            let bundle = ports.encode(frames)?;
            assert_eq!(reuse.shape.accepts(&bundle), accepted[i], "{delivery:?} case {n}");
        }
    }
    Ok(())
}

#[test]
fn an_alternative_has_one_row_of_one_port() -> Result<()> {
    let mut op = expansion();
    let OpKind::Compute { call, shape, .. } = &mut op.kind else { unreachable!() };
    *shape = tl_graph::ComputeShape::Map1To1;
    call.output = OutputDelivery::Single;
    op.outputs = [("A", "0"), ("B", "1")].map(|(new, old)| (new.into(), op.outputs[old].clone())).into();
    assert!(op.routes_alternatives());
    let reuse = Reuse::new(ValuePolicy { probe: Force, fill: Force }, &op, "op")?;
    let Shape::Bundle(ports) = &reuse.shape else { panic!("alternatives have bundles") };
    let frame = |port: &str, name: &str, values: &[i64]| {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        (Some(port.to_owned()), RecordBatch::try_from_iter([(name, column)]).unwrap())
    };
    for (frames, accepted) in [
        (vec![frame("B", "b", &[1])], true),
        (vec![frame("B", "b", &[1, 2])], false),
        (vec![frame("A", "a", &[1]), frame("B", "b", &[1])], false),
    ] {
        assert_eq!(reuse.shape.accepts(&ports.encode(&frames)?), accepted);
    }
    Ok(())
}
