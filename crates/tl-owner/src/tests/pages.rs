use super::*;
use std::time::Instant;
use tl_db::{Backend, Database};

#[test]
fn metadata_scale() {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true).unwrap();
    let mut tree = Tree::default();
    let mut next = 0;
    let large = std::env::var_os("TL_SCALE").is_some();
    for blocks in [500, 100_000, 500_000] {
        if !large && blocks > 500 {
            break;
        }
        while next < blocks {
            let end = blocks.min(next + 4096);
            let entries = (next..end).map(|i| (ordinal_key(i), digest("block", [i.to_le_bytes()]))).collect();
            db.transaction(true, |tx| tree.update(tx, entries)).unwrap();
            next = end;
        }
        let rss = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        eprintln!(
            "logical rows={} {}",
            blocks * 100000,
            rss.lines().find(|l| l.starts_with("VmHWM")).unwrap_or("unavailable")
        );
        let before = db.stats();
        let mut samples = Vec::new();
        let original = tree.clone();
        for i in 0..101u64 {
            let start = Instant::now();
            let key = (i * 7919) % blocks;
            let replacement = digest("edit", [i.to_le_bytes()]);
            let mut current = original.clone();
            db.transaction(true, |tx| {
                current.update(tx, Map::from([(ordinal_key(key), replacement.clone())]))
            })
            .unwrap();
            samples.push(start.elapsed());
            assert_ne!(current.0, original.0);
        }
        let after = db.stats();
        samples.sort();
        let per = |v: u64| v as f64 / 101.;
        eprintln!(
            "synthetic rows={} median={:?} p95={:?} queries={:.2} tx={} pages_read={:.2} pages_written={:.2} db_bytes_read={:.0} db_bytes_written={:.0}",
            blocks * 100000,
            samples[50],
            samples[95],
            per(after.queries - before.queries),
            after.transactions - before.transactions,
            per(after.pages_read - before.pages_read),
            per(after.pages_written - before.pages_written),
            per(after.bytes_read - before.bytes_read),
            per(after.bytes_written - before.bytes_written)
        );
        assert!(after.pages_written - before.pages_written <= 17 * 101);
        let mut appended = tree.clone();
        db.transaction(true, |tx| appended.update(tx, Map::from([(ordinal_key(blocks), "tail".into())])))
            .unwrap();
        db.transaction(false, |tx| {
            assert_eq!(tree.at(tx, blocks - 1)?, appended.at(tx, blocks - 1)?);
            assert!(tree.get(tx, &ordinal_key(blocks))?.is_none());
            assert_eq!(appended.at(tx, blocks)?, "tail");
            Ok(())
        })
        .unwrap();
    }
}

fn edit_page(dir: &std::path::Path, hash: &str, body: Option<&[u8]>) {
    // Faults belong only to a stopped, disposable catalog. The normal
    // transaction interface cannot change or remove an immutable page.
    let conn = rusqlite::Connection::open(dir.join("catalog.sqlite")).unwrap();
    let changed = match body {
        Some(data) => conn.execute("UPDATE pages SET body=?2 WHERE id=?1", rusqlite::params![hash, data]),
        None => conn.execute("DELETE FROM pages WHERE id=?1", [hash]),
    };
    assert_eq!(changed.unwrap(), 1);
}

#[test]
fn metadata_page_limit_counts_encoded_bytes_and_rolls_back() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut keys = Vec::new();
    for size in [65_535, 65_536] {
        let value = "x".repeat(size - 2);
        let id = db
            .transaction(true, |tx| save_page(tx, &value))
            .unwrap_or_else(|e| panic!("rejected valid {size}-byte page: {e}"));
        let raw = db.transaction(false, |tx| tx.lookup(Relation::Page, &id))?.unwrap();
        assert_eq!(raw, format!("\"{value}\"").as_bytes());
        keys.push((id, value));
    }
    let failure = db.transaction(true, |tx| {
        tx.save(Relation::Branch, "staged", b"no")?;
        save_page(tx, &"x".repeat(65_535))
    });
    assert!(
        matches!(failure, Err(Error::Definition(ref msg)) if msg.contains("64 KiB")),
        "accepted a 65537-byte metadata page: {failure:?}"
    );
    drop(db);
    let reopened = Backend::connect(dir.path(), false)?;
    reopened.transaction(false, |tx| {
        assert_eq!(tx.lookup(Relation::Branch, "staged")?, None);
        assert_eq!(tx.page(Relation::Page, "", "")?.len(), 2);
        for (hash, text) in &keys {
            assert_eq!(load_page::<String>(tx, hash)?, *text);
        }
        Ok(())
    })
}

#[test]
fn corrupt_page_cannot_be_read_or_certify_a_new_reference() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let hash = db.transaction(true, |tx| save_page(tx, &"current"))?;
    db.transaction(true, |tx| {
        assert_eq!(save_page(tx, &"current")?, hash);
        Ok(())
    })?;
    assert_eq!(db.stats().pages_written, 1);
    drop(db);
    let altered = br#""altered""#;
    edit_page(dir.path(), &hash, Some(altered));
    let db = Backend::connect(dir.path(), false)?;
    let read = db.transaction(false, |tx| load_page::<String>(tx, &hash));
    assert!(
        matches!(read, Err(Error::Definition(ref msg)) if msg.contains("checksum")),
        "valid JSON from a different page was accepted: {read:?}"
    );
    let save_again = db.transaction(true, |tx| {
        let proof = save_page(tx, &"current")?;
        tx.save(Relation::Branch, "next", proof.as_bytes())
    });
    assert!(
        matches!(save_again, Err(Error::Definition(ref msg)) if msg.contains("checksum")),
        "corrupt page certified a new reference: {save_again:?}"
    );
    db.transaction(false, |tx| {
        assert_eq!(tx.lookup(Relation::Branch, "next")?, None);
        assert_eq!(tx.lookup(Relation::Page, &hash)?.as_deref(), Some(altered.as_slice()));
        Ok(())
    })
}

#[test]
fn immutable_radix_paths_isolate_missing_siblings_across_restart() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut start = Tree::default();
    let high = 1u64 << 63;
    let positions = [
        0,
        1,
        high - 1,
        high,
        u64::MAX,
        (1 << 32) - 1,
        1 << 32,
        (1 << 32) + 1,
        49_999_999,
        9_999_999_999,
        49_999_999_999,
    ];
    let entries: Entries =
        (0..4096).chain(positions).map(|n| (format!("{n:016x}"), format!("row {n}"))).collect();
    db.transaction(true, |tx| start.insert_unique(tx, entries.clone()))?;
    let old = start.clone();
    let before = db.stats();
    let change = Map::from([(format!("{high:016x}"), "right".to_owned())]);
    db.transaction(true, |tx| start.update(tx, change.clone()))?;
    assert_ne!(old.0, start.0);
    assert!((1..=17).contains(&(db.stats().pages_written - before.pages_written)));
    let mut expected = entries.clone();
    expected.extend(change.clone());
    let saved = start.0.clone();
    db.transaction(true, |tx| start.update(tx, change.clone()))?;
    assert_eq!(start.0, saved);
    assert!(db.transaction(true, |tx| start.insert_unique(tx, change)).is_err());
    assert_eq!(start.0, saved);
    drop(db);
    let db = Backend::connect(dir.path(), false)?;
    let missing = db.transaction(false, |tx| {
        for (tree, wanted) in [(&old, entries), (&start, expected)] {
            let mut rows = Vec::new();
            tree.visit(tx, &mut |k, v| {
                rows.push((k.to_owned(), v.to_owned()));
                Ok(())
            })?;
            assert!(rows.into_iter().eq(wanted.into_iter()), "radix traversal changed values or order");
            for n in positions {
                let value =
                    if n == high && tree.0 == saved { "right".to_owned() } else { format!("row {n}") };
                assert_eq!(tree.at(tx, n)?, value);
            }
            assert_eq!(tree.get(tx, "0000000100000002")?, None);
        }
        let Page::Branch(prefix, branches) = load_page(tx, &saved)? else { panic!("no branch") };
        assert_eq!(prefix, "");
        Ok(branches[&b'8'].0.clone())
    })?;
    drop(db);
    edit_page(dir.path(), &missing, None);
    let db = Backend::connect(dir.path(), false)?;
    db.transaction(false, |tx| {
        assert_eq!(old.at(tx, high)?, format!("row {high}"));
        assert_eq!(start.at(tx, high - 1)?, format!("row {}", high - 1));
        assert_eq!(start.at(tx, u64::MAX)?, format!("row {}", u64::MAX));
        assert!(
            matches!(start.at(tx, high), Err(Error::VersionGone(ref msg)) if msg.contains("metadata page")),
            "missing selected leaf was mistaken for a missing key"
        );
        Ok(())
    })
}

#[test]
fn empty_block_update_keeps_the_existing_index() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut tree = Tree::default();
    db.transaction(true, |tx| {
        let entries = (0..129u64).map(|i| (ordinal_key(i), digest("row", [i.to_le_bytes()]))).collect();
        tree.update_blocks(tx, entries)?;
        let hash = tree.0.clone();
        tree.update_blocks(tx, Map::new())?;
        assert_eq!(tree.0, hash);
        Ok(())
    })
}

#[test]
fn record_limits_include_the_final_byte_and_preserve_existing_records() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let key = "λ".repeat(2048);
    let value = vec![3; 1 << 20];
    db.transaction(true, |tx| {
        tx.save(Relation::Pin, &key, &value)?;
        Ok(())
    })?;
    for (name, body) in [(format!("{key}a"), vec![1]), (key.clone(), vec![2; (1 << 20) + 1])] {
        let result = db.transaction(true, |tx| tx.save(Relation::Pin, &name, &body));
        assert!(
            matches!(result, Err(Error::Definition(ref msg)) if msg.contains("size limit")),
            "oversize catalog record accepted, key={} value={}",
            name.len(),
            body.len()
        );
    }
    drop(db);
    let conn = rusqlite::Connection::open(dir.path().join("catalog.sqlite")).unwrap();
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM pins", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
    let db = Backend::connect(dir.path(), false)?;
    assert_eq!(db.transaction(false, |tx| tx.lookup(Relation::Pin, &key))?, Some(value));
    Ok(())
}

#[test]
fn batched_lookup_reads_each_selected_page_once() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut tree = Tree::default();
    let entries = (0..4096).map(|n| (ordinal_key(n), n.to_string())).collect();
    db.transaction(true, |tx| tree.insert_unique(tx, entries))?;

    // One root over 16 branches of 256 ordinals, each with 16 leaves.
    // Probe only the lower half. Crossing a boundary costs just its new path.
    for n in [0u64, 1, 2, 16, 17, 128, 129, 256, 257, 2047, 2048] {
        let keys: Vec<_> = (0..n).rev().map(ordinal_key).collect();
        let before = db.stats();
        let rows = db.transaction(false, |tx| tree.get_many(tx, &keys))?;
        let after = db.stats();
        assert!(rows.into_iter().eq((0..n).rev().map(|i| Some(i.to_string()))));
        let paths = u64::from(n > 0) + n.div_ceil(256) + n.div_ceil(16);
        eprintln!(
            "keys={n} paths={paths} queries={} pages={} bytes={} writes={}",
            after.queries - before.queries,
            after.pages_read - before.pages_read,
            after.bytes_read - before.bytes_read,
            after.writes - before.writes
        );
        assert_eq!(after.transactions - before.transactions, 1);
        assert_eq!(after.writes, before.writes);
        assert_eq!(after.bytes_written, before.bytes_written);
        assert_eq!(after.pages_read - before.pages_read, paths, "repeated page read for {n} keys");
        assert_eq!(after.queries - before.queries, paths);
    }
    Ok(())
}

#[test]
fn batched_lookup_matches_the_key_map_across_edits() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut tree = Tree::default();
    let mut model = Entries::new();
    let mut seed = 0xe49e_d2bf_u64;
    let mut sample = |size| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize % size
    };
    let hash = |i: usize| digest("test-key", [i.to_le_bytes()]);
    let mut keys = (0..4096).map(hash).collect::<Vec<_>>();
    keys.extend((0..256).map(|i| format!("{}{:02x}", "f".repeat(62), i)));
    let last = "f".repeat(64);
    db.transaction(false, |tx| {
        assert_eq!(tree.get_many(tx, &keys[..128])?, vec![None; 128]);
        assert!(tree.get_many(tx, &keys[..2049]).is_err(), "oversized batch accepted");
        Ok(())
    })?;
    assert_eq!(db.stats().queries, 0);
    for step in 0..8 {
        let changes: Entries = if step == 0 {
            keys.iter().enumerate().map(|(i, k)| (k.clone(), i.to_string())).collect()
        } else {
            let mut changes: Entries = (0..129)
                .map(|i| {
                    let k = &keys[sample(keys.len())];
                    let v = if i % 3 == 0 { String::new() } else { format!("{step}:{i}") };
                    (k.clone(), v)
                })
                .collect();
            changes.insert(last.clone(), String::new());
            changes
        };
        model.extend(changes.clone());
        db.transaction(true, |tx| tree.update(tx, changes))?;
        let missing = hash(keys.len() + step);
        let mut probes = vec![last.clone(), missing.clone(), last.clone(), missing];
        probes.extend((0..124).map(|_| keys[sample(keys.len())].clone()));
        let expected = probes.iter().map(|k| model.get(k).cloned()).collect::<Vec<_>>();
        let before = db.stats();
        let actual = db.transaction(false, |tx| tree.get_many(tx, &probes))?;
        assert_eq!(actual, expected, "batch diverged from key map after update {step}");
        let after = db.stats();
        assert_eq!(after.writes, before.writes);
        assert_eq!(after.transactions - before.transactions, 1);
        let scalar = db.transaction(false, |tx| {
            probes.iter().map(|key| tree.get(tx, key)).collect::<Result<Vec<_>>>()
        })?;
        assert_eq!(actual, scalar);
        assert!(after.pages_read - before.pages_read < db.stats().pages_read - after.pages_read);
    }
    Ok(())
}

#[test]
fn batched_lookup_skips_unrelated_prefixes_and_requires_selected_leaves() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true)?;
    let mut tree = Tree::default();
    let entries = (0x1e00..=0x1e80).map(|i| (ordinal_key(i), i.to_string())).collect();
    let missing = db.transaction(true, |tx| {
        tree.insert_unique(tx, entries)?;
        let Page::Branch(_, branches) = load_page(tx, &tree.0)? else { panic!("no branch") };
        Ok(branches[&b'0'].0.clone())
    })?;
    drop(db);
    edit_page(dir.path(), &missing, None);
    let db = Backend::connect(dir.path(), false)?;

    // The first and last misses would route to the damaged child if only
    // the branching digit were checked. The other miss has no child.
    let keys = [0x1d00, 0x1e11, 0x1e90, 0x1e11, 0x1f00].map(ordinal_key);
    for value in ["old", "", "new"] {
        let changes = Map::from([(ordinal_key(0x1e11), value.to_owned())]);
        db.transaction(true, |tx| tree.update(tx, changes))?;
        let before = db.stats();
        let found = db.transaction(false, |tx| tree.get_many(tx, &keys));
        assert_eq!(found, Ok(vec![None, Some(value.into()), None, Some(value.into()), None]));
        assert_eq!(db.stats().queries - before.queries, 2);
    }
    let selected = [0x1e11, 0x1e00].map(ordinal_key);
    assert!(
        matches!(db.transaction(false, |tx| tree.get_many(tx, &selected)), Err(Error::VersionGone(_))),
        "missing leaf accepted as a key miss"
    );
    Ok(())
}
