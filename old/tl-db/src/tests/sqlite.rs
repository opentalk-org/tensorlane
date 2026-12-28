use super::*;

#[test]
fn inherited_directory_handle_does_not_extend_ownership() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let first = Sqlite::connect(dir.path(), true)?;
    // A child between fork and exec holds the same open file description.
    let inherited = first._owner.0.try_clone().unwrap();
    assert!(Sqlite::connect(dir.path(), false).is_err(), "two live owners");
    drop(first);
    let next = Sqlite::connect(dir.path(), false).expect("inherited handle extended ownership");
    drop(inherited);
    assert!(Sqlite::connect(dir.path(), false).is_err(), "lost the new owner's lock");
    drop(next);
    Sqlite::connect(dir.path(), false)?;
    Ok(())
}

#[test]
fn prefix_pages_include_the_largest_scalar_and_its_extensions() -> Result<()> {
    let high = char::MAX;
    for prefix in ["", "key:", "a\u{10ffff}", "\u{10ffff}"] {
        let dir = tempfile::tempdir().unwrap();
        let db = Sqlite::connect(dir.path(), true)?;
        let mut keys = (0..127).map(|i| format!("{prefix}{i:03}")).collect::<Vec<_>>();
        if !prefix.is_empty() {
            keys[0] = prefix.into();
        }
        keys.extend([format!("{prefix}{high}"), format!("{prefix}{high}a")]);
        db.transaction(true, |tx| {
            for key in &keys {
                tx.save(Relation::Pin, key, b"")?;
            }
            if !prefix.is_empty() {
                tx.save(Relation::Pin, "0", b"")?;
                tx.save(Relation::Pin, "z", b"")?;
            }
            Ok(())
        })?;
        db.transaction(false, |tx| {
            let first = tx.page(Relation::Pin, prefix, "")?;
            assert_eq!(first.len(), 128, "prefix {prefix:?}");
            assert_eq!(first, keys[..128]);
            assert_eq!(tx.page(Relation::Pin, prefix, &first[127])?, keys[128..]);
            assert!(tx.page(Relation::Pin, prefix, &keys[128])?.is_empty());
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_catalog_from_before_a_relation_gains_its_table_on_open() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Sqlite::connect(dir.path(), true)?;
    db.transaction(true, |tx| tx.save(Relation::Pin, "kept", b"x").map(drop))?;
    drop(db);
    // An older release created no value reuse tables.
    let old = Connection::open(dir.path().join("catalog.sqlite")).unwrap();
    old.execute_batch("DROP TABLE value_scopes; DROP TABLE value_segments;").unwrap();
    drop(old);
    let db = Sqlite::connect(dir.path(), false)?;
    db.transaction(true, |tx| tx.save(Relation::ValueScope, "scope", b"y").map(drop))?;
    db.transaction(false, |tx| {
        assert_eq!(tx.page(Relation::ValueScope, "", "")?, ["scope"]);
        assert_eq!(tx.page(Relation::Pin, "", "")?, ["kept"]);
        Ok(())
    })?;
    Ok(())
}
