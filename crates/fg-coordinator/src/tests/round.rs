use super::*;
use crate::blocks::IdGrant;
use fg_model::formats::Row;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use fg_model::wire::{IdRow, Part, Round};
use std::time::Duration;

/// The closure with no stream limits.
fn closure(i: &Intake, f: &Flight) -> Vec<(StreamId, usize)> {
    super::closure(i, &BTreeMap::new(), f)
}

/// Part 1 of stream `(1, t)` providing cell run `file` and reading `deps` live.
fn part(t: u64, file: u64, deps: &[u64], round: Round) -> Part {
    let deps = deps.iter().map(|d| FileId(*d)).collect();
    Part { deps, round, ..crate::intake::tests::part(1, t, 1, &[file]) }
}

fn intake(ids: std::ops::Range<u64>) -> Intake {
    let (mut i, mut grant) = (Intake::default(), IdGrant::default());
    grant.push(ids);
    i.lease(GenId(1), JobId(1), grant);
    i
}

#[test]
fn round_triggers() {
    let (s, window) = (Duration::from_secs, 100);
    let small = part(7, 16, &[], Round::Interval);
    assert_eq!(trigger(&small, 10, window), None);
    assert_eq!(trigger(&part(7, 16, &[], Round::Now), 10, window), Some(Trigger::Now));
    assert_eq!(trigger(&small, window, window), Some(Trigger::OutboxFull));
    assert_eq!(due(None, s(10), s(10)), Some(Trigger::Interval));
    assert_eq!(due(None, s(3), s(10)), None);
    for asked in [Trigger::JobEnd, Trigger::Now, Trigger::OutboxFull] {
        assert_eq!(due(Some(asked), s(0), s(10)), Some(asked));
    }
}

#[test]
fn parallel_round_only_when_disjoint() {
    let tables =
        |taken: Vec<((GenId, TableId), usize)>| taken.into_iter().map(|((_, t), _)| t.0).collect::<Vec<_>>();
    let flight = |tables: &[u64], files: &[u64]| Flight {
        tables: tables.iter().map(|t| TableId(*t)).collect(),
        files: files.iter().map(|f| FileId(*f)).collect(),
    };
    let mut i = intake(16..32);
    i.accept(part(7, 16, &[], Round::Interval)).unwrap();
    i.accept(part(8, 17, &[16], Round::Interval)).unwrap();
    i.accept(part(9, 18, &[], Round::Interval)).unwrap();
    assert_eq!(tables(closure(&i, &flight(&[], &[]))), [7, 8, 9], "a dep on a taken part is met");
    assert_eq!(tables(closure(&i, &flight(&[7], &[]))), [9], "8 reads 16 of table 7, in flight");
    let mut i = intake(16..32);
    i.accept(part(8, 17, &[5], Round::Interval)).unwrap();
    i.accept(part(9, 18, &[20], Round::Interval)).unwrap();
    assert!(closure(&i, &flight(&[7], &[5])).is_empty(), "a dep on an in-flight file waits");
    assert_eq!(tables(closure(&i, &flight(&[7], &[]))), [8], "5 is no open gen's: committed; 20 is not");
}

#[test]
fn stream_state_is_low_water_plus_window() {
    let (n, window) = (1000, 8);
    let mut i = intake(16..16 + n);
    for start in (16..16 + n).step_by(window) {
        // Each window of parts commits newest first; only the window stays above the low water.
        for f in (start..start + window as u64).rev() {
            i.committed(GenId(1), TableId(7), f, &[FileId(f)]);
            assert!(i.files(GenId(1)).above.len() <= window);
        }
        assert_eq!(i.files(GenId(1)).low, Some(start + window as u64).filter(|l| *l < 16 + n));
    }
    assert!(i.is_committed(FileId(500)) && i.files(GenId(1)).above.is_empty());
}

#[test]
fn id_join_fails_same_job_duplicates_and_upserts_across_jobs() {
    let row = |file: u64| Row { file: FileId(file), row: 0 };
    let part = |id: u8, file: u64| {
        let ids = vec![IdRow { id: Key([id; 16]), pos: Pos(vec![file as i64]), at: row(file) }];
        Part { ids, ..crate::intake::tests::part(1, 7, 1, &[]) }
    };
    let (a, b, committed) = (JobId(1), JobId(2), [(Key([1; 16]), (Pos(vec![3]), row(3)))]);
    let recent = [(a, &committed[..])];
    let upsert = ids(&recent, &[(b, &part(1, 20)), (b, &part(2, 21))]);
    assert_eq!(upsert, Ids { deletes: vec![RowAddr::new(FileId(3), 0)], ..Ids::default() });
    let dup = ids(&recent, &[(a, &part(1, 20))]);
    assert!(dup.failed.len() == 1 && dup.failed[0].0 == a && dup.failed[0].1.contains("[3] and [20]"));
    let same_round = ids(&[], &[(a, &part(1, 20)), (b, &part(1, 21))]);
    assert_eq!(same_round, Ids { defer: [1].into(), ..Ids::default() }, "upserts in the next round");
}
