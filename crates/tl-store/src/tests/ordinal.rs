use super::*;
use crate::db::{Backend, Database};

#[test]
fn dropping_dense_tail_matches_fresh_tree_across_leaf_and_radix_boundaries() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    for index in [0, 1, 127, 128, 129, 255, 256, 384, 512, 1024, 4096, 4224, 4097, 16420] {
        let expected = db.transaction(true, |tx| {
            let mut reference = Tree::default();
            reference.update(tx, (0..index).map(|i| (ordinal(i), i.to_string())).collect())?;
            Ok(reference)
        })?;
        let mut actual = expected.clone();
        db.transaction(true, |tx| actual.update(tx, Map::from([(ordinal(index), index.to_string())])))?;
        let history = actual.clone();
        let before = db.stats();
        db.transaction(true, |tx| actual.pop_ordinal(tx, index, false))?;
        let after = db.stats();
        assert_eq!(actual.0, expected.0, "after removing {index}");
        assert!(after.pages_read - before.pages_read <= 32, "scanned prefix at {index}");
        db.transaction(false, |tx| {
            assert_eq!(history.at(tx, index)?, index.to_string());
            assert_eq!(actual.get(tx, &ordinal(index))?, None);
            Ok(())
        })?;
        db.transaction(true, |tx| {
            assert!(history.clone().pop_ordinal(tx, index + 1, false).is_err());
            Ok(())
        })?;
    }
    Ok(())
}
