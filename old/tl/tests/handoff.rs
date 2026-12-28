use tl_api::RunState::{Cancelled, Failed, Partial, Succeeded};
use tl_cli::wait_exit;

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
