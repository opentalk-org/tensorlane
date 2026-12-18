use tl_cli::wait_exit;
use tl_coord::RunState::{Cancelled, Failed, Partial, Queued, Running, Succeeded};

#[test]
fn wait_preserves_terminal_status_even_at_deadline() {
    for (state, code) in
        [(Succeeded("abc".into()), 0), (Failed, 1), (Cancelled, 1), (Partial("bad".into()), 3)]
    {
        assert_eq!(wait_exit(&state, false), Some(code));
        assert_eq!(wait_exit(&state, true), Some(code));
    }
    for state in [Queued, Running] {
        assert_eq!(wait_exit(&state, false), None);
        assert_eq!(wait_exit(&state, true), Some(2));
    }
}

#[test]
fn publication_conflict_is_a_failure_even_after_complete_work() {
    use tl_coord::Outcome;
    use tl_store::Publication::{Advanced, FailedRef};
    let failed = |head_changed| FailedRef { run: "r".into(), commit: "work".into(), head_changed };
    for outcome in [Outcome::Complete, Outcome::Partial, Outcome::Failed] {
        let state = outcome.published(failed(true)).unwrap();
        assert_eq!(state, Failed);
        assert_eq!(wait_exit(&state, false), Some(1));
    }
    assert_eq!(Outcome::Partial.published(failed(false)).unwrap(), Partial("work".into()));
    assert_eq!(Outcome::Complete.published(Advanced("ok".into())).unwrap(), Succeeded("ok".into()));
    assert!(Outcome::Failed.published(Advanced("bad".into())).is_err());
    assert_eq!(Outcome::Cancelled.published(failed(false)).unwrap(), Cancelled);
}
