use super::*;
use crate::commit::{Change, commit};
use crate::objstore::DiskCache;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_model::formats::{CellRun, encode};
use fg_model::ids::{Domain, FileId, Pos, TableId};
use fg_testkit::{Op, TempStore};

fn key(i: u64) -> Key {
    Key::derive(Domain::Cell, &[&i.to_le_bytes()])
}

#[tokio::test]
async fn lsm_merge_streams_with_fan_in_8() -> Result<()> {
    let p = PAGE as u64;
    assert!(tiers(&[p; 7]).is_empty(), "a tier merges at 8 runs");
    let mixed = [p, 64 * p, p, p, p, p, p, p, 64 * p, p];
    assert_eq!(tiers(&mixed), [vec![0, 2, 3, 4, 5, 6, 7, 9]], "the big runs are another tier");
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    // Run r (0 is oldest) holds keys r*500 .. r*500+2000, several pages each; newer runs win.
    let mut runs = vec![];
    for r in 0..FAN_IN as u64 {
        let loc = |i: u64| (key(i), Loc { file: FileId(r + 16), row: i as u32, n: 1 });
        let mut entries: Vec<(Key, Loc)> = (r * 500..r * 500 + 2000).map(loc).collect();
        entries.sort_by_key(|e| e.0);
        let (bytes, path) = (encode(&entries)?, Path::from(format!("keymap/r{r}")));
        store.put(&path, bytes.clone().into()).await?;
        runs.insert(0, Run { path, tail: 0..bytes.len() as u64 });
    }
    s.faults.take_requests();
    let merged = merge::<Loc>(&store, &runs, Path::from("keymap/m")).await?;
    for r in s.faults.take_requests().iter().filter(|r| r.op == Op::Get) {
        assert!(r.range.end - r.range.start <= p, "one page at a time: {r:?}");
    }
    let all: Vec<(Key, Loc)> = merge_iter(&store, runs[6..].to_vec()).try_collect().await?;
    assert_eq!(all.len(), 4000, "merge_iter keeps every entry");
    let (k, older) = (key(600), FileId(16));
    let both: Vec<FileId> = all.iter().filter(|e| e.0 == k).map(|e| e.1.file).collect();
    assert_eq!(both, [FileId(17), older], "the newer run first");
    let keys: Vec<Key> = (0..7 * 500 + 2000).map(key).collect();
    let got = lookup::<Loc>(&store, &[merged], &keys).await?;
    for (i, loc) in got.iter().enumerate() {
        let newest = FileId((i as u64 / 500).min(FAN_IN as u64 - 1) + 16);
        assert_eq!(loc.map(|l| (l.file, l.row)), Some((newest, i as u32)), "key {i}");
    }
    Ok(())
}

/// Writes cell run 17 of `t`: keys 1..=n at offsets 0..n of fragment 16.
async fn cells(store: &Store, t: TableId, n: u32) -> Result<FileRef> {
    let values = Arc::new(Int64Array::from_iter_values(1..=n as i64));
    let (fragment, offsets) = (FileId(16), (0..n).collect());
    let run = CellRun {
        fragment,
        column: "y".into(),
        op_key: key(0),
        recipe: Default::default(),
        offsets,
        keys: (1..=n as u64).map(key).collect(),
        failed: vec![],
        values,
        value_meta: Default::default(),
    };
    crate::cellrun_io::write(store, t, FileId(17), &run).await
}

#[tokio::test]
async fn cold_probe_is_one_parallel_round() -> Result<()> {
    let s = TempStore::default();
    let ranges = DiskCache::open(&s.dir.path().join("writer"), 1 << 20)?;
    let writer = Store::new(Arc::new(s.faults.clone()), &s.url)?.with_disk_cache(ranges);
    let run = cells(&writer, TableId(1), 2).await?;
    s.faults.take_requests();
    assert!(super::probe(&writer, &[&run], &[key(2)]).await?[0].is_some());
    assert!(s.faults.take_requests().is_empty(), "the writer probes its own run with no request");
    // A fresh store, as on another node: no footer in memory.
    let cache = DiskCache::open(&s.dir.path().join("cache"), 1 << 20)?;
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?.with_disk_cache(cache);
    s.faults.take_requests();
    let hit = super::probe(&store, &[&run], &[key(2)]).await?;
    assert_eq!(hit[0].map(|l| (l.file, l.row)), Some((FileId(17), 1)));
    assert_eq!(s.faults.take_requests().len(), 1, "a small run's footer, Bloom and page in one GET");
    super::probe(&store, &[&run], &[key(2), key(1)]).await?;
    assert!(s.faults.take_requests().is_empty(), "a warm probe makes no request");
    Ok(())
}

#[tokio::test]
async fn a_hit_scan_probing_batch_after_batch_reads_each_page_once() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let run = cells(&store, TableId(1), 5000).await?;
    let keys: Vec<Key> = (1..=5000).map(key).collect();
    assert!(super::probe(&store, &[&run], &keys).await?.iter().all(Option::is_some));
    s.faults.take_requests();
    assert!(super::probe(&store, &[&run], &keys[..100]).await?.iter().all(Option::is_some));
    assert!(s.faults.take_requests().is_empty(), "pages read once stay in memory");
    Ok(())
}

#[tokio::test]
async fn commit_registers_tail_runs() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let t = catalog.create_table("t").await?;
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1])]));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    // Fragment 16 holds the 2 children of call key(3) of op key(0): a 1→N cache run in its tail.
    let calls = [(key(3), 0, 2)];
    let data = crate::tables::write_children(&store, t, FileId(16), &rows, (&[], &[]), key(0), &calls);
    let change =
        Change { table: t, files: vec![data.await?, cells(&store, t, 2).await?], deletes: vec![], job: None };
    assert!(cache_runs(&store, &catalog, &[key(0)]).await?.is_empty(), "not before the round");
    commit(&store, &catalog, std::slice::from_ref(&change)).await?;
    let runs = cache_runs(&store, &catalog, &[key(0)]).await?;
    assert_eq!(runs[0], Run::from(&change.files[1]), "cell runs and fragments, newest first");
    // A fresh store, as on another node, reads the footers from the tails.
    let fresh = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    // A cell run's entries carry value keys (`CellLoc`); a fragment's 1→N run, rows (`Loc`).
    let cell = lookup::<fg_logic::commit::CellLoc>(&fresh, &runs[..1], &[key(1)]).await?;
    let hit = [cell[0].map(|c| c.at), lookup::<Loc>(&fresh, &runs[1..], &[key(3)]).await?[0]];
    let got: Vec<_> = hit.iter().map(|h| h.map(|l| (l.file, l.row, l.n))).collect();
    assert_eq!(got, [Some((FileId(17), 0, 1)), Some((FileId(16), 0, 2))]);
    let files = catalog.cell_runs(&[key(0)]).await?;
    let children = crate::tables::children(&fresh, &files[1], hit[1].unwrap()).await?;
    assert_eq!(children.column(0).as_ref(), rows.column(0).as_ref(), "a hit reads its children");
    Ok(())
}

#[test]
fn past_the_cap_the_least_recently_used_bloom_filters_go() {
    // A long stream drops its oldest filters one by one, not the whole cache at once.
    let mut blooms = Blooms::default();
    let put = |b: &mut Blooms, run: &str| b.put(run.into(), Bytes::from(vec![0; 10]), 30);
    for run in ["a", "b", "c"] {
        put(&mut blooms, run);
    }
    assert!(blooms.get("a").is_some(), "under the cap all stay");
    put(&mut blooms, "d");
    let kept = ["a", "b", "c", "d"].map(|run| blooms.get(run).is_some());
    assert_eq!(kept, [true, false, true, true], "b was the least recently used");
    put(&mut blooms, "c");
    let kept = ["a", "c", "d"].map(|run| blooms.get(run).is_some());
    assert_eq!((kept, blooms.bytes), ([true; 3], 30), "a run put again replaces its own filter");
}

#[tokio::test]
async fn the_writer_of_a_fragment_checks_a_new_id_against_it_with_no_read() -> Result<()> {
    let s = TempStore::default();
    let ranges = DiskCache::open(&s.dir.path().join("writer"), 1 << 20)?;
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?.with_disk_cache(ranges);
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..100).map(|i| format!("k{i}"))));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&(0..100).map(|i| Pos(vec![i])).collect::<Vec<_>>()));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let fragment = crate::tables::write_fragment(&store, TableId(1), FileId(16), &rows).await?;
    s.faults.take_requests();
    let new = crate::tables::id_keys(&StringArray::from(vec!["new"]))?;
    assert!(lookup::<fg_model::formats::Row>(&store, &[Run::from(&fragment)], &new).await?[0].is_none());
    assert!(s.faults.take_requests().is_empty(), "an append's _id check reads nothing its writer wrote");
    Ok(())
}

#[tokio::test]
async fn a_cold_probe_of_one_key_reads_its_page_not_the_whole_bloom_filter() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let loc = |i: u64| (key(i), Loc { file: FileId(16), row: i as u32, n: 1 });
    let mut entries: Vec<(Key, Loc)> = (0..200_000).map(loc).collect();
    entries.sort_by_key(|e| e.0);
    let (bytes, path) = (encode(&entries)?, Path::from("keymap/big"));
    store.put(&path, bytes.clone().into()).await?;
    let run = Run { path, tail: 0..bytes.len() as u64 };
    s.faults.take_requests();
    let got = lookup::<Loc>(&store, std::slice::from_ref(&run), &[key(7)]).await?;
    assert_eq!(got[0].map(|l| l.row), Some(7));
    let read: u64 = s.faults.take_requests().iter().map(|r| r.range.end - r.range.start).sum();
    assert!(read <= WHOLE + PAGE as u64, "the 250 KB filter grows with the run: read {read} B");
    Ok(())
}

#[tokio::test]
async fn bucketed_keymap_prunes_unrelated_buckets_before_io() -> Result<()> {
    assert_eq!(fg_logic::commit::bucket_bits(1_000), 0);
    assert_eq!(fg_logic::commit::bucket_bits(fg_logic::commit::BUCKET_ROWS), 0);
    assert_eq!(fg_logic::commit::bucket_bits(fg_logic::commit::BUCKET_ROWS * 4), 2);
    assert_eq!(fg_logic::commit::bucket_bits(1_000_000_000), 12);

    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let loc = |i: u64| (key(i), Loc { file: FileId(16), row: i as u32, n: 1 });
    let mut entries: Vec<(Key, Loc)> = (0..4_000).map(loc).collect();
    entries.sort_by_key(|e| e.0);
    let bits = 4u8; // 16 hash buckets
    let (bytes, ranges) = encode_bucketed(&entries, bits)?;
    assert_eq!(ranges.len(), 16, "4k uniform BLAKE3 keys fill all 16 buckets");
    let path = Path::from("keymap/bucketed");
    store.put(&path, bytes.into()).await?;
    let runs: Vec<BucketedRun> = ranges
        .into_iter()
        .map(|(bucket, tail)| BucketedRun { run: Run { path: path.clone(), tail }, bits, bucket })
        .collect();

    // Probing 1 key must touch ONLY its 1 matching bucket (1 range GET, never the other 15 buckets).
    s.faults.take_requests();
    let probe = key(42);
    let got = lookup_bucketed::<Loc>(&store, &runs, &[probe]).await?;
    assert_eq!(got[0].map(|l| l.row), Some(42));
    let reqs = s.faults.take_requests();
    assert_eq!(reqs.len(), 1, "single-key probe across 16 buckets should issue 1 GET, got {reqs:?}");

    // Probing a batch of keys across multiple buckets finds every key accurately.
    let batch: Vec<Key> = (0..50).map(key).collect();
    let got_batch = lookup_bucketed::<Loc>(&store, &runs, &batch).await?;
    for (i, hit) in got_batch.into_iter().enumerate() {
        assert_eq!(hit.map(|l| l.row), Some(i as u32));
    }
    Ok(())
}
