//! A partly repeated call and the runs after it look for the newest answers.
use crate::values::{
    Reuse,
    tests::{Index, Repeat, Rows, operation, page, ready},
};
use std::sync::Arc;
use tl_core::Result;
use tl_types::{
    ValueMode::{Force, Off},
    ValuePolicy,
};

/// Returns the called arguments. The worker answers `doubled` arguments.
fn run(index: &Index, marks: &[&str], probe: tl_types::ValueMode, args: &[&str]) -> Result<Vec<String>> {
    let op = operation();
    let marks: Vec<_> = marks.iter().map(|mark| (*mark).into()).collect();
    let mut reuse = Reuse::new(ValuePolicy { probe, fill: Force }, &op, "op")?.answering(&marks);
    // The registry of this process would let two tests wait for each other.
    reuse.flights = Some(Arc::default());
    let (mut worker, mut rows) = (Repeat::default(), Rows::default());
    let binding = crate::invocation::Binding::new(&op)?;
    ready(reuse.run(&binding, page(args), &mut worker, &mut rows, index, 0))?;
    Ok(worker.calls)
}

#[test]
fn repeated_rows_hide_their_earlier_answers() -> Result<()> {
    let index = Index::default();
    run(&index, &[], Force, &["a", "b"])?;
    // `big` is too large to keep, so a note tells that it was repeated.
    assert_eq!(run(&index, &["new", ""], Off, &["a", "a"])?, ["a", "a"]);
    run(&index, &["new", ""], Off, &["big"])?;
    let notes = index.0.lock().unwrap().values().filter(|batch| batch.num_rows() == 0).count();
    assert_eq!(notes, 1);
    assert_eq!(run(&index, &["new", ""], Force, &["a", "b", "c"])?, ["c"]);
    assert_eq!(run(&index, &["new"], Force, &["a", "b"])?, ["b"], "a whole repeat has no earlier answers");
    assert_eq!(run(&index, &[], Force, &["a", "b"])?, [""; 0], "another branch keeps its own");
    Ok(())
}

#[test]
fn a_failed_row_is_never_answered_by_its_earlier_value() -> Result<()> {
    let index = Index::default();
    run(&index, &[], Force, &["a", "b"])?;
    assert!(run(&index, &["new", ""], Off, &["a", "bad"]).is_err());
    assert_eq!(run(&index, &["new", ""], Force, &["a", "b"])?, ["a"]);
    Ok(())
}
