use super::*;
use fg_store::catalog::Catalog;

async fn catalog(dir: &tempfile::TempDir) -> Catalog {
    Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap()
}

#[tokio::test]
async fn blocks_persist_before_grant_and_rise_across_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (t, u) = (TableId(1), TableId(2));
    let b = Blocks::new(catalog(&dir).await);
    let mut first = vec![];
    for _ in 0..3 {
        first.push(b.next(Counter::Block(t)).await.unwrap());
    }
    assert!(first.is_sorted() && first[0] > 0, "{first:?}");
    assert_eq!(b.next(Counter::Block(u)).await.unwrap(), 1, "one counter per table");
    // A crash forgets the reserved chunk; the next run never reuses a block and sorts after.
    drop(b);
    let b = Blocks::new(catalog(&dir).await);
    let later = b.next(Counter::Block(t)).await.unwrap();
    assert!(later > *first.last().unwrap(), "{later} after {first:?}");
    let (j1, j2) = (b.next(Counter::Job).await.unwrap(), b.next(Counter::Job).await.unwrap());
    assert!(0 < j1 && j1 < j2);
}

#[tokio::test]
async fn file_ids_never_collide_across_gens() {
    let dir = tempfile::tempdir().unwrap();
    let b = Blocks::new(catalog(&dir).await);
    let (mut g1, mut g2) = (IdGrant::default(), IdGrant::default());
    let mut all = vec![];
    let mut sizes = vec![];
    for _ in 0..8 {
        let r = b.ids(&mut g1).await.unwrap();
        sizes.push(r.end - r.start);
        all.extend([r, b.ids(&mut g2).await.unwrap()]);
    }
    assert_eq!(sizes, [16, 32, 64, 128, 256, 512, 1024, 1024]);
    all.sort_by_key(|r| r.start);
    assert!(all[0].start > 0, "id 0 is Lance's");
    assert!(all.windows(2).all(|w| w[0].end <= w[1].start), "{all:?}");
    // A refill is due once half of the latest block is used.
    let last = g1.latest();
    assert!(!g1.refill_due(FileId(last.start)));
    assert!(g1.refill_due(FileId(last.start + 512)));
}
