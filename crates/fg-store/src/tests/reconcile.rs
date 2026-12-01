use super::*;
use crate::commit::commit_with;
use crate::snapshot::{restore, snapshot};
use crate::tables::{Change, write_fragment};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use fg_model::ids::Pos;
use std::sync::Arc;

#[tokio::test]
async fn reconcile_overwrites_lance_past_the_head() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let t = cat.create_table("t").await?;
    let (ids, pos): (ArrayRef, ArrayRef) =
        (Arc::new(StringArray::from(vec!["a"])), Arc::new(Pos::to_arrow(&[Pos(vec![7, 0])])));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let change = |t, file| Change { table: t, files: vec![file], deletes: vec![], job: None };
    let mut last = None;
    for round in 1..4u64 {
        let file = write_fragment(&store, t, FileId(15 + round), &rows).await?;
        last = Some(file.path.clone());
        let mut changes = vec![change(t, file)];
        if round == 2 {
            let late = cat.create_table("late").await?; // created after the head snapshot
            changes.push(change(late, write_fragment(&store, late, FileId(30), &rows).await?));
        }
        commit_with(&store, &cat, &changes, RoundRecord { round, ..Default::default() }).await?;
        snapshot(&cat, &store, 4 - round).await?; // only round 1's snapshot becomes the head
    }
    store.delete(vec![last.unwrap()]).await?;
    let back = Catalog::open(restore(&store, s.dir.path()).await?.unwrap().to_str().unwrap()).await?;
    assert_eq!(reconcile(&store, &back).await?, 1, "round 2 adopted, round 3 lost a file");
    assert_eq!(back.head_row(t).await?.map(|h| (h.version, h.lance)), Some((2, 2)));
    assert_eq!(back.files(t, 2).await?.iter().map(|f| f.id.0).collect::<Vec<_>>(), [16, 17]);
    let late = back.table_id("late").await?.expect("a table made after the snapshot is re-created");
    assert_eq!(back.head_row(late).await?.map(|h| (h.version, h.lance)), Some((1, 1)));
    let next = async |c: &str| back.reserve(c, 1).await.unwrap().start;
    let counters = (next("files").await, next("rounds").await, next("tables").await, next("blocks/1").await);
    assert_eq!(counters, (31, 4, 3, 8), "no id the store holds is handed out again");
    let at = async |v| read_manifest(store.lance(), &manifest_path(&store, t, v), None).await.unwrap();
    assert_eq!(at(3).await.fragments, at(2).await.fragments, "version 3 rewritten with the head");
    Ok(())
}
