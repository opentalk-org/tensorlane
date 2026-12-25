use super::*;
use tl_db::{Backend, Database};

#[test]
fn dropping_dense_tail_matches_fresh_tree_across_leaf_and_radix_boundaries() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    for index in [0, 1, 127, 128, 129, 255, 256, 384, 512, 1024, 4096, 4224, 4097, 16420] {
        let expected = db.transaction(true, |tx| {
            let mut reference = Tree::default();
            reference.update(tx, (0..index).map(|i| (ordinal_key(i), i.to_string())).collect())?;
            Ok(reference)
        })?;
        let mut actual = expected.clone();
        db.transaction(true, |tx| actual.update(tx, Map::from([(ordinal_key(index), index.to_string())])))?;
        let history = actual.clone();
        let before = db.stats();
        db.transaction(true, |tx| actual.trim_ordinals(tx, index..index + 1, false))?;
        let after = db.stats();
        assert_eq!(actual.0, expected.0, "after removing {index}");
        assert!(after.pages_read - before.pages_read <= 32, "scanned prefix at {index}");
        db.transaction(false, |tx| {
            assert_eq!(history.at(tx, index)?, index.to_string());
            assert_eq!(actual.get(tx, &ordinal_key(index))?, None);
            Ok(())
        })?;
        db.transaction(true, |tx| {
            assert!(history.clone().trim_ordinals(tx, index + 1..index + 2, false).is_err());
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn suffix_is_removed_by_boundary_path_without_changing_history() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let build = |end: u64| {
        db.transaction(true, |tx| {
            let mut tree = Tree::default();
            tree.update(tx, (0..end).map(|i| (ordinal_key(i), i.to_string())).collect())?;
            Ok(tree)
        })
    };
    let total = 16_421;
    let history = build(total)?;
    db.transaction(true, |tx| {
        for invalid in [total..total, 0..total - 1, 2..total + 1] {
            assert!(
                history.clone().trim_ordinals(tx, invalid, false).is_err(),
                "accepted the wrong prior extent"
            );
        }
        Ok(())
    })?;
    for keep in [16_400, 4097, 4096, 4048, 513, 400, 256, 254, 129, 128, 127, 17, 1, 0] {
        let mut tree = history.clone();
        let before = db.stats();
        db.transaction(true, |tx| tree.trim_ordinals(tx, keep..total, false))?;
        let after = db.stats();
        assert_eq!(tree.0, build(keep)?.0, "wrong retained prefix at {keep}");
        assert!(after.pages_read - before.pages_read <= 32, "scanned discarded suffix at {keep}");
        assert!(after.pages_written - before.pages_written <= 17, "rewrote discarded suffix at {keep}");
        db.transaction(false, |tx| {
            assert_eq!(history.at(tx, keep)?, keep.to_string());
            assert!(tree.get(tx, &ordinal_key(keep))?.is_none());
            Ok(())
        })?;
    }
    Ok(())
}
