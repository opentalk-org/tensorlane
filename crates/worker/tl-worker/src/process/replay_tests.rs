use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array};

use super::*;

fn batch(port: &str, values: &[i64]) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
    let mut frame = RecordBatch::try_from_iter([("value", column)]).unwrap();
    frame.schema_metadata_mut().insert("tl.port".into(), port.into());
    frame
}

fn replay(by_port: bool) -> Replay {
    Replay { enabled: true, by_port, ..Replay::default() }
}

#[test]
fn legs_of_a_tuple_can_be_cut_elsewhere_but_alternatives_keep_their_order() {
    for by_port in [false, true] {
        let mut replay = replay(by_port);
        for (port, value) in [("0", 1), ("1", 3), ("0", 2), ("1", 4)] {
            assert!(replay.suffix(batch(port, &[value]), 100).unwrap().is_some());
        }
        replay.begin(false);
        let first = replay.suffix(batch("0", &[1, 2]), 100);
        if !by_port {
            assert!(first.unwrap_err().to_string().contains("emitted prefix"));
            continue;
        }
        assert_eq!(first.unwrap(), None);
        assert!(replay.check().unwrap_err().to_string().contains("emitted prefix"));
        assert_eq!(replay.suffix(batch("1", &[3, 4, 5]), 100).unwrap(), Some(batch("1", &[5])));
        replay.check().unwrap();
    }
}

#[test]
fn frames_that_join_other_parents_deliver_the_same_rows() {
    let part = |parent: &str, values: &[i64]| {
        let mut frame = batch("", values);
        frame.schema_metadata_mut().insert("tl.parent".into(), parent.into());
        frame
    };
    let mut replay = replay(false);
    let first = vec![part("0", &[1]), part("1", &[2, 3])];
    assert_eq!(replay.fresh(first.clone(), 100).unwrap(), first);
    replay.begin(false);
    assert_eq!(replay.fresh(vec![part("0", &[1])], 100).unwrap(), []);
    let rest = vec![part("1", &[2, 3, 4]), part("2", &[5])];
    assert_eq!(replay.fresh(rest, 100).unwrap(), [part("1", &[4]), part("2", &[5])]);
    // The same values of another parent are another result.
    replay.begin(false);
    let moved = replay.fresh(vec![part("0", &[1, 2])], 100).unwrap_err();
    assert!(moved.to_string().contains("emitted prefix"));
}

#[tokio::test]
async fn a_page_that_the_worker_never_took_is_sent_again() {
    let mut replay = replay(false);
    replay.cursors.insert("x".into(), Cursor::default());
    replay.begin(true);
    let frame = Arc::new(Frame::encode(&batch("", &[1, 2]), FrameMode::Inline).unwrap());
    replay.store("x", &frame, FrameMode::Inline, (2, true)).unwrap();
    assert_eq!(replay.given()["x"], (0, false), "nothing was sent");
    replay.begin(true);
    let (mut host, _worker) = UnixStream::pair().unwrap();
    assert!(replay.resend("x", &mut host).await.unwrap());
    assert_eq!(replay.given()["x"], (2, false));
    assert!(!replay.resend("x", &mut host).await.unwrap());
}

#[test]
fn an_attempt_reads_at_least_as_far_as_those_before_it() {
    let mut replay = replay(false);
    replay.cursors.insert("x".into(), Cursor::default());
    let position = |rows, ended| IteratorPositions::from([("x".to_owned(), (rows, ended))]);
    replay.begin(true);
    assert!(replay.check().is_err(), "no position");
    replay.report(position(2, false));
    replay.begin(true);
    // It failed sooner, which says nothing about the next one.
    replay.report(position(1, false));
    assert_eq!(replay.consumed(), None);
    replay.begin(true);
    replay.report(position(1, true));
    assert!(replay.check().unwrap_err().to_string().contains("iterator position"));
    replay.begin(true);
    replay.report(position(2, true));
    assert_eq!(replay.consumed(), Some(position(2, true)));
}

#[test]
fn a_call_of_another_run_repeats_what_the_failed_one_left() {
    let kept = UnitEvidence::default();
    let call = |values: &[i64], position| {
        let mut replay = Replay::default();
        replay.cursors.insert("x".into(), Cursor::default());
        let mut replay = replay.follow(Some(kept.clone()));
        replay.begin(true);
        let done = values.iter().try_for_each(|value| {
            replay.fresh(vec![batch("", &[*value])], 100).map(|fresh| assert_eq!(fresh.len(), 1))
        });
        replay.report(IteratorPositions::from([("x".to_owned(), position)]));
        let done = done.and_then(|()| replay.check());
        replay.save().unwrap();
        done.map_err(|error| error.to_string())
    };
    call(&[10, 11], (3, false)).unwrap();
    let left = kept.lock().unwrap().clone();
    for (values, position, text) in [
        (vec![10, 11, 12], (2, true), "iterator position"),
        (vec![10, 12], (3, true), "changed an emitted prefix"),
        (vec![10], (3, true), "within an emitted prefix"),
    ] {
        assert!(call(&values, position).unwrap_err().contains(text), "{text}");
        assert!(kept.lock().unwrap().streams[""].0 >= 2, "a shorter call takes nothing back");
        *kept.lock().unwrap() = left.clone();
    }
    call(&[10, 11, 12], (5, true)).unwrap();
    assert_eq!(kept.lock().unwrap().positions["x"], (5, true));
    assert_eq!(kept.lock().unwrap().streams[""].0, 3);
}

#[test]
fn a_call_that_outgrows_the_limit_cannot_be_repeated() {
    let mut replay = replay(false);
    assert!(replay.suffix(batch("", &[1]), RETAINED as usize).unwrap().is_some() && replay.enabled());
    assert!(replay.suffix(batch("", &[2]), 1).unwrap().is_some() && !replay.enabled());
    assert!(!Replay::default().enabled());
}
