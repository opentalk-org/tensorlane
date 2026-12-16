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
