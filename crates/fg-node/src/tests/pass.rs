//! What a Range call reads again (`pass.rs`): held rows, rows past the hold, and hashes kept
//! until the worker reports them read.
use super::tests::{Reduce, Sunk, Worker, rows, run, spec};
use super::*;
use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::ids::{FileId, Pos};
use std::{sync::Mutex, time::Duration, time::Instant};

#[tokio::test]
async fn links_hold_the_rows_the_worker_consumed() {
    // All six rows go out at once; each checkpoint's link ends at the rows read before it.
    let s = run(&Arc::new(Worker::default()), Start::default(), 0, (6, HOLD, false)).await;
    let his: Vec<_> = s.links().iter().map(|l| l.reads.first().and_then(|r| r.hi.clone())).collect();
    assert_eq!(his[..3], [Some(Pos(vec![0, 2])), Some(Pos(vec![0, 4])), Some(Pos(vec![0, 6]))]);
}
#[tokio::test]
async fn second_passes_and_restarts_past_the_hold_read_the_store_again() {
    let ys =
        |s: &Sunk| s.0.iter().map(|b| b.column(0).as_primitive::<Int64Type>().value(0)).collect::<Vec<_>>();
    let s = run(&Arc::new(Worker(Mutex::default(), Some(9), 1, true)), Start::default(), 1, (1, HOLD, false))
        .await;
    assert_eq!(ys(&s), [1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6].map(|x| 10 * x), "pass 1 from the store");
    assert!(s.outs("Chain")[0].contains("Returned"));
    // Holding nothing, the restart after link 0 reads rows 3.. from the store, and live rows it
    // already sent are not sent twice.
    let w = Arc::new(Worker(Mutex::default(), Some(3), 1, false));
    let s = run(&w, Start::default(), 1, (1, 0, false)).await;
    assert_eq!((ys(&s), w.0.lock().unwrap().len()), ([1, 2, 3, 4, 5, 6].map(|x| 10 * x).to_vec(), 2));
}
#[tokio::test]
async fn unreported_live_rows_keep_only_their_hashes() {
    // Live rows (in no stored file) decoded off the wire, their columns in one buffer with a wide
    // column: until the worker reports them read, only their `_pos` and `__fg_h` stay held.
    let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
    let mut r = Range::new(spec(0, false), w.clone(), Start::default());
    r.hold = 1 << 20;
    for x in 1..=6 {
        let pad = Arc::new(LargeBinaryArray::from_vec(vec![&[7u8; 512 << 10][..]])) as ArrayRef;
        let mut cols: Vec<(String, ArrayRef)> = vec![("pad".into(), pad)];
        let b = rows(&[x]);
        cols.extend(b.schema().fields().iter().map(|f| f.name().clone()).zip(b.columns().iter().cloned()));
        let (batch, file) = (RecordBatch::try_from_iter(cols).unwrap(), FileId(900 + x as u64));
        let Msg::Rows { batch, .. } =
            Msg::decode(Msg::Rows { batch, file }.encode().unwrap().into()).unwrap()
        else {
            panic!("rows")
        };
        r.feed(Event::Rows { input: 0, batch, file }, s).await.unwrap();
    }
    r.feed(Event::End { input: 0 }, s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while r.status == ChainStatus::Open {
        assert!(Instant::now() < end, "the reduce returns");
        tokio::task::yield_now().await;
        r.replies(s, None).await.unwrap();
    }
    assert!(s.outs("Chain")[0].contains("Returned"));
    assert_eq!(
        w.1.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "6 rows' hashes fit the hold: no store read"
    );
}
#[tokio::test]
async fn unreported_reads_past_the_hold_are_hashed_from_the_store() {
    // Kept in memory or read again from the store, the link hashes the same rows.
    let mut seen = vec![];
    for hold in [HOLD, 1] {
        let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
        let mut r = Range::new(spec(0, false), w.clone(), Start::default());
        r.hold = hold;
        for x in 1..=6 {
            r.feed(Event::Rows { input: 0, batch: rows(&[x]), file: FileId(100 + x as u64) }, s)
                .await
                .unwrap();
        }
        r.feed(Event::End { input: 0 }, s).await.unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while r.status == ChainStatus::Open {
            assert!(Instant::now() < end, "the reduce returns");
            tokio::task::yield_now().await;
            r.replies(s, None).await.unwrap();
        }
        assert!(s.outs("Chain")[0].contains("Returned"));
        seen.push((s.links()[0].input_digest, w.1.load(std::sync::atomic::Ordering::SeqCst)));
    }
    assert_eq!(seen[0].0, seen[1].0, "the same input digest");
    assert_eq!((seen[0].1, seen[1].1), (0, 1), "rows past the hold come from one store read");
}
#[tokio::test]
async fn a_small_value_rides_its_record_with_no_blob() {
    // A value of at most `INLINE` IPC bytes is held in its record (its catalog row): no pack.
    let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
    let mut r = Range::new(Spec { value: Some("v".into()), ..spec(0, false) }, w.clone(), Start::default());
    r.feed(Event::Rows { input: 0, batch: rows(&[1]), file: FileId(901) }, s).await.unwrap();
    r.feed(Event::End { input: 0 }, s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while r.status == ChainStatus::Open {
        assert!(Instant::now() < end, "the reduce returns");
        tokio::task::yield_now().await;
        r.replies(s, None).await.unwrap();
    }
    let values = s.outs("Value");
    assert!(values.len() == 1 && values[0].contains("Inline"), "{values:?}");
}
