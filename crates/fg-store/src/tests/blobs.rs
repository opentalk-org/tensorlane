use super::*;
use crate::objstore::DiskCache;
use fg_testkit::{Op, TempStore};
use std::sync::Arc;

fn blob(i: u8, len: usize) -> (Key, Bytes) {
    (Key([i; 16]), Bytes::from(vec![i; len]))
}

#[tokio::test]
async fn pack_rules() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let mib = 1 << 20;
    let mut w = PackWriter::new(FileId(1));
    for i in 0..32 {
        let (k, b) = blob(i, mib);
        assert!(w.push(k, b).is_none(), "blob {i} fits the pack");
    }
    let (k, b) = blob(0, mib);
    assert!(w.push(k, b).is_none(), "a known hash adds nothing");
    assert_eq!(w.push(blob(40, 1).0, blob(40, 1).1).map(|b| b.len()), Some(1), "32 MiB is full");
    let mut small = PackWriter::new(FileId(2));
    assert!(small.push(blob(50, 10).0, blob(50, 10).1).is_none());
    let large = small.push(blob(51, 5 * mib).0, blob(51, 5 * mib).1);
    assert_eq!(large.map(|b| b.len()), Some(5 * mib), "a blob over 4 MiB is not shared");
    let mut own = PackWriter::new(FileId(3));
    assert!(own.push(blob(51, 5 * mib).0, blob(51, 5 * mib).1).is_none(), "it is a pack of its own");
    let pack = w.finish(&store).await?;
    assert_eq!(pack.tail.start, 32 * mib as u64, "the key-map run follows the blobs");
    let at = locate(&store, &[run(&pack)], &[Key([7; 16])]).await?[0].expect("located");
    assert_eq!((at.pack, at.off, at.len), (FileId(1), 7 * mib as u64, mib as u64));
    assert_eq!(read(&store, at, 0..mib as u64).await?, blob(7, mib).1);
    Ok(())
}

#[tokio::test]
async fn range_reads_coalesce_and_read_ahead() -> Result<()> {
    let s = TempStore::default();
    let cache = DiskCache::open(&s.dir.path().join("cache"), 64 << 20)?;
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?.with_disk_cache(cache);
    let mut w = PackWriter::new(FileId(1));
    w.push(blob(9, 10).0, blob(9, 10).1);
    let data: Bytes = (0..1_000_000u32).map(|i| i as u8).collect::<Vec<u8>>().into();
    w.push(Key([1; 16]), data.clone());
    let span = Span { pack: FileId(1), off: 10, len: data.len() as u64 };
    w.finish(&Store::new(Arc::new(s.faults.clone()), &s.url)?).await?; // another process wrote it
    let gets = || {
        s.faults.take_requests().into_iter().filter(|r| r.op == Op::Get).map(|r| (r.range.start, r.range.end))
    };
    gets().for_each(drop);
    assert_eq!(read(&store, span, 10..20).await?, data.slice(10..20));
    assert_eq!(gets().collect::<Vec<_>>(), [(10, 10 + BLOCK)], "one block read ahead");
    assert_eq!(read(&store, span, 100..200).await?, data.slice(100..200));
    assert_eq!(gets().count(), 0, "served from the block");
    assert_eq!(read(&store, span, 300_000..900_000).await?, data.slice(300_000..900_000));
    let gaps = [(10 + BLOCK, 1_000_010)];
    assert_eq!(gets().collect::<Vec<_>>(), gaps, "adjacent blocks in one GET, up to the end");
    assert_eq!(read(&store, span, 999_990..2_000_000).await?, data.slice(999_990..));
    Ok(())
}

#[tokio::test]
async fn blob_hash_locates_through_the_key_map() -> Result<()> {
    let s = TempStore::default();
    let mut w = PackWriter::new(FileId(4));
    (0..100).for_each(|i| assert!(w.push(blob(i, 100).0, blob(i, 100).1).is_none()));
    let pack = w.finish(&Store::new(Arc::new(s.faults.clone()), &s.url)?).await?;
    // Another process: no footer in memory.
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    s.faults.take_requests();
    let found = locate(&store, &[run(&pack)], &[Key([42; 16]), Key([200; 16])]).await?;
    assert_eq!(found, [Some(Span { pack: FileId(4), off: 4200, len: 100 }), None]);
    assert_eq!(s.faults.take_requests().len(), 1, "one probe, no scan");
    assert_eq!(key(&"ab".repeat(32))?, Key([0xab; 16]));
    assert_eq!(key(&hash(b"abc"))?.0[..4], [0x64, 0x37, 0xb3, 0xac], "BLAKE3, hex");
    Ok(())
}

#[tokio::test]
async fn a_pack_this_process_wrote_is_read_from_the_disk_cache() -> Result<()> {
    let s = TempStore::default();
    let cache = DiskCache::open(&s.dir.path().join("cache"), 64 << 20)?;
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?.with_disk_cache(cache);
    let mut w = PackWriter::new(FileId(1));
    let data: Bytes = (0..600_000u32).map(|i| i as u8).collect::<Vec<u8>>().into();
    w.push(blob(9, 10).0, blob(9, 10).1);
    w.push(Key([1; 16]), data.clone());
    w.finish(&store).await?;
    s.faults.take_requests();
    let span = Span { pack: FileId(1), off: 10, len: data.len() as u64 };
    assert_eq!(read(&store, span, 0..u64::MAX).await?, data, "the whole blob, every block");
    assert_eq!(read(&store, Span { pack: FileId(1), off: 0, len: 10 }, 0..10).await?, blob(9, 10).1);
    assert!(s.faults.take_requests().is_empty(), "the upload left its blocks in the disk cache");
    Ok(())
}

#[tokio::test]
async fn the_blobs_of_a_call_are_read_at_once_ahead_of_their_reader() -> Result<()> {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, StringArray, StructArray};
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let mut spans = vec![];
    for p in 1..=3 {
        let mut w = PackWriter::new(FileId(p));
        w.push(blob(p as u8, 1000).0, blob(p as u8, 1000).1);
        w.finish(&store).await?;
        spans.push(Span { pack: FileId(p), off: 0, len: 1000 });
    }
    let hashes: ArrayRef = Arc::new(StringArray::from(vec!["h"; 3]));
    let at = FixedSizeBinaryArray::try_from_iter(spans.iter().map(|s| formats::blob_at(*s)))?;
    let fields = [("hash", hashes.clone()), ("name", hashes), ("at", Arc::new(at) as ArrayRef)];
    let cells = StructArray::try_from(fields.to_vec())?;
    let rows = RecordBatch::try_from_iter([("p", Arc::new(cells) as ArrayRef)])?;
    s.faults.inject(Op::Get, "", fg_testkit::Action::Block);
    s.faults.take_requests();
    ahead(&store, &rows);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while s.faults.blocked() < 3 {
        assert!(std::time::Instant::now() < deadline, "the three GETs start at once");
        tokio::task::yield_now().await;
    }
    s.faults.clear("");
    for (p, span) in spans.into_iter().enumerate() {
        assert_eq!(read(&store, span, 0..u64::MAX).await?, blob(p as u8 + 1, 1000).1);
    }
    assert_eq!(s.faults.take_requests().len(), 3, "the reader sends no GET of its own");
    Ok(())
}

#[tokio::test]
async fn small_blobs_in_one_pack_coalesce_into_one_ahead_get() -> Result<()> {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, StringArray, StructArray};
    let s = TempStore::default();
    let mut w = PackWriter::new(FileId(1));
    let mut spans = vec![];
    for i in 0..50u8 {
        assert!(w.push(blob(i, 64).0, blob(i, 64).1).is_none());
        spans.push(Span { pack: FileId(1), off: i as u64 * 64, len: 64 });
    }
    w.finish(&Store::new(Arc::new(s.faults.clone()), &s.url)?).await?;
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let hashes: ArrayRef = Arc::new(StringArray::from(vec!["h"; 50]));
    let at = FixedSizeBinaryArray::try_from_iter(spans.iter().map(|s| formats::blob_at(*s)))?;
    let fields = [("hash", hashes.clone()), ("name", hashes), ("at", Arc::new(at) as ArrayRef)];
    let rows =
        RecordBatch::try_from_iter([("p", Arc::new(StructArray::try_from(fields.to_vec())?) as ArrayRef)])?;
    s.faults.take_requests();
    ahead(&store, &rows);
    for (i, span) in spans.into_iter().enumerate() {
        assert_eq!(read(&store, span, 0..u64::MAX).await?, blob(i as u8, 64).1);
    }
    assert_eq!(s.faults.take_requests().len(), 1, "50 packed 64 B blobs fit one 256 KiB read-ahead GET");
    Ok(())
}
