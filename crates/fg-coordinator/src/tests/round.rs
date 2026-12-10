use super::*;
use crate::blocks::IdGrant;
use fg_model::formats::Row;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use fg_model::wire::{Landed, PackFile, Part, Round};
use std::time::Duration;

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
        tables: tables.iter().map(|t| (TableId(*t), 1)).collect(),
        files: files.iter().map(|f| FileId(*f)).collect(),
        open: Default::default(),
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
fn a_part_with_an_uploading_pack_commits_only_after_its_landed() {
    let none = Flight::default();
    let tables = |i: &Intake| closure(i, &none).into_iter().map(|((_, t), n)| (t.0, n)).collect::<Vec<_>>();
    let mut i = intake(16..32);
    let packs = vec![PackFile { id: FileId(20), size: 10, tail: 0..10 }];
    i.accept(Part { packs, pending: vec![FileId(20)], ..part(7, 16, &[], Round::Interval) }).unwrap();
    i.accept(part(8, 17, &[20], Round::Interval)).unwrap();
    assert!(tables(&i).is_empty(), "pack 20 is uploading: neither its part nor its reader commits");
    i.landed((GenId(1), TableId(7)), &Landed { seq: 1, files: vec![FileId(20)] });
    assert_eq!(tables(&i), [(7, 1), (8, 1)], "landed, both commit");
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
fn a_part_wider_than_its_column_waits_for_the_column_to_widen() {
    use crate::validate::{Hits, Stored, plan};
    use arrow_schema::{DataType, DataType::*, Field, Schema};
    let frag = |seq: u64, ty: DataType| {
        let columns = vec![("v".to_string(), serde_json::to_string(&Field::new("v", ty, true)).unwrap())];
        let files =
            vec![fg_model::wire::DataFile { id: FileId(seq), rows: 1, columns, ..Default::default() }];
        let part = Part { table: TableId(1), seq, files, ..Default::default() };
        crate::intake::Pending { part, ids: vec![], probed: 0 }
    };
    let stored = |ty| Stored::from([(TableId(1), Arc::new(Schema::new(vec![Field::new("v", ty, true)])))]);
    let taken = [((GenId(1), TableId(1)), vec![frag(1, Int64), frag(2, Float64)])];
    let wide = plan(&taken, |_| JobId(1), &Hits::new(), &stored(Int64), &[]);
    assert_eq!((wide.keep, wide.failed), (vec![1], vec![]), "the float part waits for the widen");
    assert_eq!(wide.widen, [(JobId(1), TableId(1), Field::new("v", Float64, true))]);
    let first = plan(&taken, |_| JobId(1), &Hits::new(), &Stored::new(), &[]);
    assert!(first.keep == [1] && first.widen.is_empty(), "wider than its round: the next round widens");
    let two =
        [((GenId(1), TableId(1)), vec![frag(1, Float64)]), ((GenId(2), TableId(1)), vec![frag(2, Int64)])];
    let mixed = plan(&two, |_| JobId(1), &Hits::new(), &Stored::new(), &[]);
    assert_eq!((mixed.keep, mixed.failed), (vec![0, 1], vec![]), "the ints commit first, whatever the order");
    let narrow = [((GenId(1), TableId(1)), vec![frag(1, Int64)])];
    let late = plan(&narrow, |_| JobId(1), &Hits::new(), &stored(Float64), &[]);
    let cast = vec![("v".to_string(), serde_json::to_string(&Field::new("v", Float64, true)).unwrap())];
    assert_eq!(
        (late.keep, late.failed, late.recast),
        (vec![0], vec![], vec![(0, 1, cast)]),
        "its writer casts it up"
    );
}

#[test]
fn a_row_its_round_voids_is_not_a_duplicate_of_its_rewrite() {
    // A stream call restarted before its first link voids the rows it yielded and yields them again:
    // the voided row and its rewrite are in the same round, in one part or two.
    use crate::validate::{Hits, Stored, plan};
    let at = |file: u64| (Key([1; 16]), (Pos(vec![1, 0, 2]), Row { file: FileId(file), row: 0 }));
    let part = |seq: u64, ids, voids| {
        let part = Part { table: TableId(1), seq, voids, ..Default::default() };
        crate::intake::Pending { part, ids, probed: 0 }
    };
    let one = [((GenId(1), TableId(1)), vec![part(1, vec![at(5), at(6)], vec![(FileId(5), vec![0])])])];
    let two = vec![part(1, vec![at(5)], vec![]), part(2, vec![at(6)], vec![(FileId(5), vec![0])])];
    for taken in [one.to_vec(), vec![((GenId(1), TableId(1)), two)]] {
        let p = plan(&taken, |_| JobId(1), &Hits::new(), &Stored::new(), &[]);
        assert_eq!(p.failed, vec![], "the voided row is gone");
    }
    // The round before wrote it, still in flight (a chain's `Links::context` hit): voided, it is gone.
    let hits = Hits::from([(TableId(1), vec![(JobId(1), vec![(at(5).0, (Pos::default(), at(5).1.1))])])]);
    let taken = [((GenId(1), TableId(1)), vec![part(2, vec![at(6)], vec![(FileId(5), vec![0])])])];
    let p = plan(&taken, |_| JobId(1), &hits, &Stored::new(), &[]);
    assert_eq!(p.failed, vec![], "a hit it voids is gone");
}

#[test]
fn id_join_fails_same_job_duplicates_and_upserts_across_jobs() {
    use crate::validate::{At, Ids, ids};
    let row = |file: u64| Row { file: FileId(file), row: 0 };
    let id =
        |id: u8, file: u64| -> Vec<(Key, At)> { vec![(Key([id; 16]), (Pos(vec![file as i64]), row(file)))] };
    let (a, b, committed) = (JobId(1), JobId(2), id(1, 3));
    let hits = [(a, &committed[..])];
    let upsert = ids(&hits, &[(b, &id(1, 20)), (b, &id(2, 21))], &[]);
    assert_eq!(upsert, Ids { deletes: vec![RowAddr::new(FileId(3), 0)], ..Ids::default() });
    let dup = ids(&hits, &[(a, &id(1, 20))], &[]);
    assert!(dup.failed.len() == 1 && dup.failed[0].0 == a && dup.failed[0].1.contains("[3] and [20]"));
    let same_round = ids(&[], &[(a, &id(1, 20)), (b, &id(1, 21))], &[]);
    assert_eq!(same_round, Ids { defer: [1].into(), ..Ids::default() }, "upserts in the next round");
    // A restarted chain rewriting a row its own kept links wrote replaces it; another's row fails.
    let own = |file| [fg_model::formats::Loc { file: FileId(file), row: 0, n: 1 }];
    let rewrite = ids(&hits, &[(a, &id(1, 20))], &[&own(3)]);
    assert_eq!(rewrite, Ids { deletes: vec![RowAddr::new(FileId(3), 0)], ..Ids::default() });
    assert_eq!(ids(&hits, &[(a, &id(1, 20))], &[&own(4)]).failed.len(), 1, "not its chain's row");
}

#[tokio::test]
async fn a_round_validates_only_while_it_holds_its_tables() {
    // R1-4: an edit holding `t` must not commit between a round's `_id` and type checks and its commit.
    let (c, _store) = crate::leases::tests::coordinator().await;
    let rpc =
        fg_model::wire::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false };
    let fg_model::wire::Reply::Write(w) = c.control(rpc, vec![]).await.unwrap().reply else { panic!() };
    let edit = c.0.locks.lock([w.table]).await;
    // A part with an `_id`, which validation looks up in the table.
    let at = (Pos(vec![w.blocks.start, 0]), Row { file: FileId(w.ids.start), row: 0 });
    let part = Part { generation: w.generation, table: w.table, seq: 1, ..Part::default() };
    let pending = crate::intake::Pending { part, ids: vec![(Key([5; 16]), at)], probed: 0 };
    assert!(c.0.publish(pending).is_ok());
    // The round took the part and waits for `t` before it validates, queued on the table's lock
    // (a system op checking `t` after the append may queue there too).
    let taken = || c.0.intake.lock().unwrap().streams().next().is_none();
    let waiting = async || taken() && c.0.locks.holders(w.table) >= 3;
    fg_testkit::eventually(Duration::from_secs(5), waiting).await;
    let committed = || c.0.intake.lock().unwrap().state(w.generation, w.table).map(|s| s.seq);
    assert_eq!(committed(), Some(0), "nothing commits while the edit holds t");
    drop(edit);
}

#[tokio::test]
async fn a_compaction_keeps_a_job_void_committed_after_it_read() {
    // A job's void of a row the compaction read, committed before the compaction's round: the
    // rewrite brought the row back.
    use crate::tables::{Change, FileKind};
    let (c, _s) = crate::leases::tests::coordinator().await; // t: a, b
    let (s, x) = (&c.0, Arc::new(arrow_array::Int64Array::from(vec![3, 4])) as arrow_array::ArrayRef);
    let id = Arc::new(arrow_array::StringArray::from(vec!["c", "d"])) as arrow_array::ArrayRef;
    let more = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
    c.control(
        fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![more],
    )
    .await
    .unwrap();
    let t = s.catalog.table_id("t").await.unwrap().unwrap();
    let head = s.catalog.head(t).await.unwrap().unwrap();
    let (files, read) =
        (s.catalog.files(t, head).await.unwrap(), s.catalog.lance_version(t, head).await.unwrap());
    let fragments: Vec<FileId> = files.iter().filter(|f| f.id == f.fragment).map(|f| f.id).collect();
    let ids = 1 << 30..(1 << 30) + 8;
    let done =
        crate::gc::compact::compact(&s.store, t, read.unwrap(), &files, ids.clone(), &[]).await.unwrap();
    let void =
        Change { table: t, files: vec![], deletes: vec![RowAddr::new(fragments[0], 0)], job: Some(JobId(7)) };
    crate::pipeline::commit_round(&s.store, &s.catalog, &s.blocks, &[void], Default::default(), &[t].into())
        .await
        .unwrap();
    // The compaction's lease and its part, as its node sends them.
    let (generation, job) = (GenId(1 << 30), JobId(8));
    let compact = fg_model::lease::Work::System(fg_model::lease::SystemOp::Compact { fragments });
    let mut lease = fg_model::lease::Lease::new(job, generation, t, compact, ids);
    lease.lance = vec![(t, read.unwrap())];
    s.fleet.lock().unwrap().leases.insert(generation, crate::leases::Held { node: 0, stream: None, lease });
    let data = done.written.into_iter().filter(|f| f.kind == FileKind::Fragment).map(|f| {
        let columns = f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c)));
        DataFile {
            id: f.id,
            rows: f.rows,
            size: f.size,
            tail: f.tail,
            columns: columns.collect(),
            extra: f.extra,
            span: f.span,
            stats: vec![],
        }
    });
    let part = Part { generation, table: t, seq: 1, files: data.collect(), ..Part::default() };
    let kept = vec![((generation, t), vec![Pending { part, ids: vec![], probed: 0 }])];
    let jobs = HashMap::from([((generation, t), job)]);
    let (mut moves, mut cf) = (BTreeMap::new(), BTreeMap::new());
    let chain = (&mut Default::default(), &Default::default(), &mut BTreeMap::new(), true);
    commit_parts(s, &kept, &jobs, &BTreeMap::new(), (&mut moves, &mut cf), chain).await.unwrap();
    let query = "SELECT _id FROM t ORDER BY _id".into();
    let sql = fg_model::rpc::Rpc::Sql { query, params: "[]".into(), ir: None };
    let rows = c.control(sql, vec![]).await.unwrap().rows;
    let ids: Vec<String> = rows
        .iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
            col.iter().map(|v| v.unwrap_or_default().to_owned()).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids, ["b", "c", "d"], "a stays void");
}

#[tokio::test]
async fn work_per_round_stays_flat_as_files_grow() {
    // A round's `_id` probe costs GETs for the runs committed since the last round, not for all.
    let (c, s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    // The coordinator's own store, cold for runs nodes wrote: here, a fresh one.
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let pending = |id: u8| Pending {
        part: Part { generation: GenId(1), table: t, seq: 1, ..Part::default() },
        ids: vec![(Key([id; 16]), (Pos::default(), Row { file: FileId(1), row: 0 }))],
        probed: 0,
    };
    let mut gets = vec![];
    for round in 0..6u8 {
        for i in 0..2 {
            let id: arrow_array::ArrayRef =
                Arc::new(arrow_array::StringArray::from(vec![format!("{round}-{i}")]));
            let x: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![i]));
            let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
            c.control(
                fg_model::rpc::Rpc::Append {
                    source_id: "t".into(),
                    options: Default::default(),
                    replace: false,
                },
                vec![rows],
            )
            .await
            .unwrap();
        }
        s.faults.take_requests();
        let taken = vec![((GenId(1), t), vec![pending(round)])];
        crate::validate::hits(&store, &c.0.catalog, &taken, &[]).await.unwrap();
        gets.push(fg_testkit::Counts::of(&s.faults.take_requests()).get);
    }
    assert!(gets[1..].iter().all(|g| *g <= 2), "GETs per round, 2 new fragments each: {gets:?}");
}

#[tokio::test]
async fn a_rounds_id_probe_reads_only_the_versions_its_ids_hit() {
    // It read every version row of the table each round: work that grew with the table's age.
    let (c, _s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    for i in 0..50 {
        let id: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec![format!("r{i}")]));
        let x: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![i]));
        let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
        c.control(
            fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows],
        )
        .await
        .unwrap();
    }
    let ids = ["r3", "r40", "new"]
        .map(|id| (fg_logic::keys::id_hash(id), (Pos::default(), Row { file: FileId(1), row: 0 })));
    let part = Part { generation: GenId(1), table: t, seq: 1, ..Part::default() };
    let taken = vec![((GenId(1), t), vec![Pending { part, ids: ids.to_vec(), probed: 0 }])];
    let (hits, read) = crate::validate::hits(&c.0.store, &c.0.catalog, &taken, &[]).await.unwrap();
    let matched: usize = hits[&t].iter().map(|(_, side)| side.len()).sum();
    assert_eq!((matched, read), (2, 2), "the versions of r3 and r40 only");
}

#[tokio::test]
async fn a_rounds_id_probe_reads_pages_only_on_a_bloom_hit() {
    // Each round read a Bloom block and a page of every run committed since the lease for each of
    // its keys: a stream's checks grew with its earlier rounds (N-cell, 200k rows).
    let (c, s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let mut gets = vec![];
    for round in 0..5 {
        // Runs past a whole-tail read (64 KiB), so pages are reads of their own.
        let id: arrow_array::ArrayRef =
            Arc::new(arrow_array::StringArray::from_iter_values((0..4000).map(|i| format!("{round}-{i}"))));
        let x: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from_iter_values(0..4000));
        let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
        c.control(
            fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows],
        )
        .await
        .unwrap();
        let new = (0..200).map(|i| fg_logic::keys::id_hash(&format!("new-{round}-{i}")));
        let ids = new.map(|k| (k, (Pos::default(), Row { file: FileId(1), row: 0 }))).collect();
        let part = Part { generation: GenId(1), table: t, seq: 1, ..Part::default() };
        let taken = vec![((GenId(1), t), vec![Pending { part, ids, probed: 0 }])];
        s.faults.take_requests();
        crate::validate::hits(&store, &c.0.catalog, &taken, &[]).await.unwrap();
        gets.push(fg_testkit::Counts::of(&s.faults.take_requests()).get);
    }
    // Its new run's Bloom block, then a page per false positive: ~1% of 200 keys per earlier run,
    // doubled for slack.
    let flat = gets.iter().enumerate().all(|(r, g)| *g as usize <= 3 + 4 * r);
    assert!(flat, "GETs per round: {gets:?}");
}

#[tokio::test]
async fn a_rounds_id_probe_skips_rows_a_committed_delete_removed() {
    // A restarted call's void of its open link's row committed; its rewrite must not hit deleted rows.
    // A wholly deleted fragment is not in the head at all, while its `_id` run stays.
    let (c, _s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    for (ids, gone) in [(vec!["r1", "r2"], "r1"), (vec!["r3"], "r3")] {
        let x: arrow_array::ArrayRef =
            Arc::new(arrow_array::Int64Array::from_iter_values(0..ids.len() as i64));
        let id: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(ids));
        let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
        c.control(
            fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows],
        )
        .await
        .unwrap();
        let delete = fg_model::rpc::Rpc::Delete { source_id: "t".into(), ids: vec![gone.into()] };
        c.control(delete, vec![]).await.unwrap();
    }
    let ids = ["r1", "r2", "r3"]
        .map(|id| (fg_logic::keys::id_hash(id), (Pos::default(), Row { file: FileId(1), row: 0 })));
    let part = Part { generation: GenId(1), table: t, seq: 1, ..Part::default() };
    let taken = vec![((GenId(1), t), vec![Pending { part, ids: ids.to_vec(), probed: 0 }])];
    let (hits, _) = crate::validate::hits(&c.0.store, &c.0.catalog, &taken, &[]).await.unwrap();
    let hit: Vec<Key> = hits[&t].iter().flat_map(|(_, side)| side.iter().map(|h| h.0)).collect();
    assert_eq!(hit, [fg_logic::keys::id_hash("r2")], "r1 and r3 are deleted");
}
