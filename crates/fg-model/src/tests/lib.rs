use super::*;

#[test]
fn user_text_keeps_the_cause_and_drops_internals() {
    let df = "Schema error: No field named nope. Valid fields are t._id, t._pos, t.__fg_h, t.id, t.\"x y\", t._job.";
    assert_eq!(
        user_text(df),
        "Schema error: No field named nope. Valid fields are t._id, t.id, t.\"x y\", t._job."
    );
    let nested = "gen 1: view: No field named x.\nValid fields are nox._id, nox.__fg_h.\nmore";
    assert_eq!(user_text(nested), "gen 1: view: No field named x.\nValid fields are nox._id.\nmore");
    let path = "Arrow error: Invalid argument error: column v at /home/u/.cargo/registry/src/x.rs:12 is bad";
    assert_eq!(user_text(path), "column v is bad");
    assert_eq!(
        user_text("table t has no column __fg_h"),
        "table t has no column __fg_h",
        "a name the user gave"
    );
    let failure = Error::Invalid(df.into()).failure();
    assert!(!failure.message.contains("__fg_"), "the wire form is the user text");
}
