use tl_api::RunState::{Cancelled, Failed, Partial, Queued, Running, Succeeded};
use tl_cli::wait_exit;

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
fn status_preserves_progress_and_ignores_fields_of_later_versions() {
    use serde_json::{from_value, json};
    use tl_api::Status;

    for (state, wire) in [
        (Queued, json!("Queued")),
        (Running, json!("Running")),
        (Failed, json!("Failed")),
        (Cancelled, json!("Cancelled")),
        (Succeeded("abc".into()), json!({"Succeeded":"abc"})),
        (Partial("bad".into()), json!({"Partial":"bad"})),
    ] {
        let expected = Status {
            run: "r-1".into(),
            sequence: 4_294_967_301,
            state,
            completed_rows: 50_000_000_000,
            prefetched_rows: 17,
            failed_rows: 3,
        };
        let mut frame = json!({
            "run":"r-1", "sequence":4294967301_u64, "state":wire,
            "completed_rows":50000000000_u64, "prefetched_rows":17, "failed_rows":3
        });
        assert_eq!(json!(expected), frame);
        assert_eq!(from_value::<Status>(frame.clone()).unwrap(), expected);
        // Answers may gain fields (docs/sdk.md, Wire format). None changes the others.
        frame["later"] = json!("field");
        assert_eq!(from_value::<Status>(frame).unwrap(), expected);
    }
}
