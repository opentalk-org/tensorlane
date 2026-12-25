use super::*;
use tl_db::{Backend, Database};

fn once(key: &str, body: &str) -> Once {
    Once::new("someone", key, "Edit", body.as_bytes())
}

#[test]
fn an_answer_belongs_to_its_change_and_its_request() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let first = once("a", "one");
    let run = Answer::Run("r1".into());
    // The change failed, so nothing answers a repeat.
    let failed = db.transaction(true, |tx| {
        record(tx, &first, run.clone())?;
        Err::<(), _>(invalid("stale"))
    });
    assert!(failed.is_err());
    assert_eq!(db.transaction(false, |tx| answered(tx, &first))?, None);
    db.transaction(true, |tx| record(tx, &first, run.clone()))?;
    assert_eq!(db.transaction(false, |tx| answered(tx, &first))?, Some(run.clone()));
    assert!(db.transaction(false, |tx| answered(tx, &once("a", "two"))).is_err());
    let other = Once::new("another", "a", "Edit", b"one");
    assert_eq!(db.transaction(false, |tx| answered(tx, &other))?, None);
    assert!(db.transaction(true, |tx| record(tx, &first, run.clone())).is_err());
    db.transaction(true, |tx| unanswer(tx, &first))?;
    assert_eq!(db.transaction(false, |tx| answered(tx, &first))?, None);
    db.transaction(true, |tx| record(tx, &first, run))
}

#[test]
fn old_answers_are_removed_as_new_ones_come() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let at = |key: &str, hour| {
        db.transaction(true, |tx| record_at(tx, &once(key, ""), Answer::Run(key.into()), hour))
    };
    let known = |key: &str| {
        Ok::<_, tl_core::Error>(db.transaction(false, |tx| answered(tx, &once(key, "")))?.is_some())
    };
    at("old", 100)?;
    at("kept", 101)?;
    at("day", 124)?;
    assert!(known("old")?, "removed within a day");
    // An answer that was replaced lives as long as any other.
    db.transaction(true, |tx| unanswer(tx, &once("kept", "")))?;
    at("kept", 110)?;
    at("later", 126)?;
    assert!(!known("old")? && known("kept")? && known("day")? && known("later")?);
    Ok(())
}
