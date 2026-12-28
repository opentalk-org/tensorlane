use crate::assignment::ready::*;
use arrow_array::{ArrayRef, Int64Array};
use tl_core::runtime;
use tl_storage::Local;
use tl_stream::call_permutation;

fn labels(rows: std::ops::Range<u64>) -> RecordBatch {
    let array: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.map(|i| i as i64)));
    RecordBatch::try_from_iter([("v", array)]).unwrap()
}

fn column(batch: &RecordBatch) -> &[i64] {
    batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values()
}

#[tokio::test]
async fn completion_trace_survives_reopen_reframing_and_page_boundary() -> Result<()> {
    let dir = tempfile::tempdir().map_err(runtime)?;
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let path = dir.path().join("catalog");
    let store = Owner::create(&path, objects.clone())?;
    // The 63-wide reversal straddles both 1024 and 65536. The middle
    // metadata page is deliberately identity except its first 47 rows.
    let rows = SEQUENCE_PAGE * 3 + 29;
    let positions = (0..rows)
        .step_by(63)
        .flat_map(|start| {
            let block = start..(start + 63).min(rows);
            if (SEQUENCE_PAGE..SEQUENCE_PAGE * 3).contains(&start) {
                block.collect::<Vec<_>>()
            } else {
                block.rev().collect::<Vec<_>>()
            }
        })
        .collect::<Vec<_>>();
    let mut seq = Sequence::default();
    let mut trace = Trace::default();
    let mut expected = 0;
    for &pos in &positions {
        seq.record(pos, &labels(pos..pos + 1))?;
        while let Some(batch) = seq.pop() {
            assert_eq!(column(&batch), &[expected]);
            expected += 1;
        }
        if seq.delivered.is_multiple_of(SEQUENCE_PAGE) && !seq.deltas.is_empty() {
            store.write(|tx, _| trace.save(tx, seq.delivered, &seq.deltas))?;
            seq.deltas.clear();
        }
    }
    assert_eq!(expected, rows as i64);
    store.write(|tx, _| trace.save(tx, seq.delivered, &seq.deltas))?;
    assert!(store.read(|tx, _| trace.0.get(tx, &tl_owner::ordinal_key(2)))?.is_none());
    drop(store);
    let reopened = Owner::open(&path, objects)?;
    let wrong = Replay::new(trace.0.0.clone());
    assert_eq!(wrong.positions(&reopened, 0, 1, SEQUENCE_PAGE - 1), Err(Error::PlanStale));
    let gone = Replay::new("not-a-directory".into());
    assert!(matches!(gone.positions(&reopened, 0, 1, rows), Err(Error::VersionGone(_))));
    for width in [513, 2017] {
        let frames = stream::iter(
            (0..rows).step_by(width).map(move |start| Ok(labels(start..(start + width as u64).min(rows)))),
        )
        .boxed();
        let replayed = Replay::new(trace.0.0.clone());
        let mut read = replay(reopened.clone(), frames, replayed, rows);
        let mut expected = positions.iter();
        while let Some(batch) = read.try_next().await? {
            for &row in column(&batch) {
                assert_eq!(Some(row as u64), expected.next().copied());
            }
        }
        assert_eq!(expected.next(), None);
    }
    Ok(())
}

#[tokio::test]
async fn demand_stops_at_first_publishable_pair() -> Result<()> {
    let dir = tempfile::tempdir().map_err(runtime)?;
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let mut seq = Sequence::default();
    let rows = 256;
    for pos in 0..rows {
        seq.record(pos ^ 1, &labels(pos..pos + 1))?;
        while seq.pop().is_some() {}
    }
    let mut trace = Trace::default();
    store.write(|tx, _| trace.save(tx, seq.delivered, &seq.deltas))?;
    let trace = Replay::new(trace.0.0);
    // Each projected slice retains a one-MiB Arrow backing buffer.
    // Requesting all 256 before the first pair would exceed the cursor cap.
    let values = labels(0..(1 << 17));
    let input = stream::iter((0..rows).map(move |pos| Ok(values.slice(pos as usize, 1)))).boxed();
    let mut output = replay(store, input, trace, rows);
    for pair in (0..rows as i64).step_by(2) {
        let batch = output.try_next().await?.unwrap();
        assert_eq!(column(&batch), &[pair + 1, pair]);
    }
    assert!(output.try_next().await?.is_none());
    Ok(())
}

#[test]
fn ready_ranks_interleave_by_canonical_membership() -> Result<()> {
    for count in [1, 2, 3, 5, 7, 63, 64, 127] {
        let scope = InvocationScope::Ranks { count, assignment: tl_graph::RankAssignment::RoundRobinV1 };
        let trace: Vec<u32> = (0..64).rev().chain((64..121).rev()).collect();
        let ordered = call_permutation(scope, &trace)?;
        assert_eq!(ordered.len(), trace.len());
        for rank in 0..count {
            let expected = trace.iter().filter(|&&i| i % count == rank);
            assert!(ordered.iter().skip(rank as usize).step_by(count as usize).eq(expected));
        }
    }
    Ok(())
}
