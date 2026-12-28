use crate::{commits::*, pending};
use tl_db::{Backend, Database};

fn sized(len: usize) -> Entry {
    let mut entry = Entry { op: Some(String::new()), ..Entry::default() };
    let padding = len - encode(&entry).unwrap().len();
    entry.op = Some("a".repeat(padding));
    assert_eq!(encode(&entry).unwrap().len(), len);
    entry
}

#[test]
fn manifest_pages_bound_each_fragment_and_reject_a_missing_tail() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Backend::connect(dir.path(), true)?;
    for size in [65535, 65536, 65537, 1 << 20] {
        let entry = sized(size);
        let expected = encode(&entry)?;
        let key = db.transaction(true, |tx| entry.save(tx))?;
        let actual = db.transaction(false, |tx| Entry::load(tx, &key))?;
        assert_eq!(encode(&actual)?, expected);
        if size <= 65536 {
            assert_eq!(db.transaction(false, |tx| tl_owner::load_page_bytes(tx, &key))?.len(), size);
            continue;
        }
        let parts: Vec<Hash> = db.transaction(false, |tx| tl_owner::load_page(tx, &key))?;
        assert_eq!(parts.len(), size.div_ceil(65536));
        let tail = parts.last().unwrap();
        let data = db.transaction(false, |tx| tl_owner::load_page_bytes(tx, tail))?;
        assert_eq!(data.len(), size - 65536 * (parts.len() - 1));
        assert!(matches!(db.transaction(true, |tx| tx.remove(Relation::Page, tail)), Err(Error::PlanStale)));
        drop(db);
        {
            let conn = rusqlite::Connection::open(dir.path().join("catalog.sqlite")).unwrap();
            assert_eq!(conn.execute("DELETE FROM pages WHERE id=?1", [tail]).unwrap(), 1);
        }
        db = Backend::connect(dir.path(), false)?;
        assert!(matches!(db.transaction(false, |tx| Entry::load(tx, &key)), Err(Error::VersionGone(_))));
        db.transaction(true, |tx| tx.save(Relation::Page, tail, b"{}"))?;
        let read = db.transaction(false, |tx| Entry::load(tx, &key));
        assert!(matches!(read, Err(Error::Definition(msg)) if msg.contains("checksum")));
    }
    let entry = sized((1 << 20) + 1);
    let status = db.transaction(true, |tx| entry.save(tx));
    assert!(
        matches!(status, Err(Error::Definition(msg)) if msg.contains("record limit")),
        "oversized manifest record"
    );
    Ok(())
}

#[test]
fn wide_source_discards_only_disposable_observations() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut entry = sized(1 << 20);
    entry.observers.insert(LineageId("stale".into()), pending::ChangeObserver::new(vec![1]));
    let expected = entry.op.clone();
    let key = db.transaction(true, |tx| entry.save(tx))?;
    let actual = db.transaction(false, |tx| Entry::load(tx, &key))?;
    assert_eq!(actual.op, expected);
    assert!(actual.observers.is_empty());
    Ok(())
}
