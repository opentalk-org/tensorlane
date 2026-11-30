use super::*;
use arrow_array::{ArrayRef, Int64Array};
fn reply(x: i64) -> RecordBatch {
    RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![x])) as ArrayRef)]).unwrap()
}
#[test]
fn actor_limits_and_idle_rules() {
    let mut s = Session::new(true);
    assert!(s.idle_stop(), "no calls since the last checkpoint");
    let big = BYTES + 1;
    assert!(s.admit(big), "one oversized call proceeds alone");
    let _first = s.send("step", 10);
    assert!(!s.admit(big) && s.admit(10));
    let rest: Vec<_> = (1..CALLS).map(|_| s.send("step", 10)).collect();
    assert!(!s.admit(1), "at most 64 unanswered calls");
    s.answered(Ok(reply(1)));
    assert!(s.admit(1) && !s.idle_stop(), "a call answered after the checkpoint keeps the process");
    for _ in &rest[1..] {
        s.answered(Ok(reply(2)));
    }
    s.answered(Ok(reply(3)));
    s.checkpointed("h".repeat(64));
    assert!(s.idle_stop(), "right after a checkpoint reply");
    assert_eq!(s.stop(), Ok(()));
    s.send("step", 1);
    s.answered(Ok(reply(4)));
    assert_eq!(s.stop(), Err(vec![(CALLS as u64, "step".to_owned())]), "names the unsaved calls");
}
#[tokio::test]
async fn crash_fails_in_flight_calls_and_restarts_from_the_last_link() {
    for resume in [true, false] {
        let mut s = Session::new(resume);
        let (a, b, c) = (s.send("m", 1), s.send("m", 1), s.send("m", 1));
        s.answered(Ok(reply(1)));
        s.checkpointed("c".repeat(64));
        s.answered(Ok(reply(2)));
        let restart = s.crashed();
        assert!(matches!(c.await.unwrap(), Err(Error::Failed(_))), "in flight raises at once");
        assert_eq!((a.await.unwrap().is_ok(), b.await.unwrap().is_ok()), (true, true));
        let state = resume.then(|| "c".repeat(64));
        assert_eq!(restart, Restart { generation: 1, resume: state });
        let later = s.send("m", 1);
        assert_eq!(s.seq(), 4, "seq continues after the crash");
        s.answered(Ok(reply(5)));
        assert!(later.await.unwrap().is_ok(), "no later call raises for the crash");
        let cancelled = s.send("m", 1);
        s.cancel();
        assert!(cancelled.await.unwrap().unwrap_err().to_string().contains("cancelled"));
    }
}
