use super::*;
use crate::db::{Backend, Database};
use std::time::Instant;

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
            let entries = (next..end).map(|i| (ordinal(i), digest("block", [i.to_le_bytes()]))).collect();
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
            db.transaction(true, |tx| current.update(tx, Map::from([(ordinal(key), replacement.clone())])))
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
        db.transaction(true, |tx| appended.update(tx, Map::from([(ordinal(blocks), "tail".into())])))
            .unwrap();
        db.transaction(false, |tx| {
            assert_eq!(tree.at(tx, blocks - 1)?, appended.at(tx, blocks - 1)?);
            assert!(tree.get(tx, &ordinal(blocks))?.is_none());
            assert_eq!(appended.at(tx, blocks)?, "tail");
            Ok(())
        })
        .unwrap();
    }
}
