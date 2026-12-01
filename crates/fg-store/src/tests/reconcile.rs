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

#[tokio::test]
async fn reconcile_replays_catalog_edits_in_round_order() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let (ids, pos): (ArrayRef, ArrayRef) =
        (Arc::new(StringArray::from(vec!["a"])), Arc::new(Pos::to_arrow(&[Pos(vec![7, 0])])));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let mut next_file = 16;
    let mut round = 0;
    let mut commit = async |t: Option<TableId>, edits: Vec<(TableId, CatalogEdit)>| -> Result<()> {
        let mut changes = vec![];
        if let Some(t) = t {
            next_file += 1;
            let files = vec![write_fragment(&store, t, FileId(next_file), &rows).await?];
            changes.push(Change { table: t, files, deletes: vec![], job: None });
        }
        round += 1;
        commit_with(&store, &cat, &changes, RoundRecord { round, edits, ..Default::default() }).await
    };
    let t = cat.create_table("t").await?;
    commit(Some(t), vec![]).await?;
    snapshot(&cat, &store, 1).await?;
    let recipe = fg_model::record::Recipe {
        table_id: t,
        column_name: "z".into(),
        op_key: fg_model::ids::Key([1; 16]),
        job: None,
        defined: crate::catalog::now(),
        args: Default::default(),
        recipe: fg_model::ids::Key([2; 16]),
        removed: None,
    };
    commit(None, vec![(t, CatalogEdit::Recipe(recipe)), cat.renamed("t", "t2").await?]).await?;
    let u = cat.create_table("u").await?;
    commit(Some(u), vec![]).await?;
    commit(None, vec![cat.dropped("u").await?]).await?;
    let u2 = cat.create_table("u").await?;
    commit(Some(u2), vec![]).await?;
    let back = Catalog::open(restore(&store, s.dir.path()).await?.unwrap().to_str().unwrap()).await?;
    reconcile(&store, &back).await?;
    assert_eq!(back.table_id("t").await?, None, "the rename after the snapshot is replayed");
    assert_eq!(back.table_id("t2").await?, Some(t));
    assert_eq!(back.recipes(t).await?.iter().map(|r| r.column_name.as_str()).collect::<Vec<_>>(), ["z"]);
    assert_eq!(back.table_id("u").await?, Some(u2), "the drop is replayed, then the name's reuse");
    assert!(back.table_row(u).await?.dropped.is_some());
    assert_eq!(back.head_row(u2).await?.map(|h| h.version), cat.head_row(u2).await?.map(|h| h.version));
    Ok(())
}

#[tokio::test]
async fn a_cell_only_tables_edits_ride_the_rounds_other_manifest() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let (ids, pos): (ArrayRef, ArrayRef) =
        (Arc::new(StringArray::from(vec!["a"])), Arc::new(Pos::to_arrow(&[Pos(vec![7, 0])])));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let (t, u) = (cat.create_table("t").await?, cat.create_table("u").await?);
    let change = |t, file| Change { table: t, files: vec![file], deletes: vec![], job: None };
    let first = [change(t, write_fragment(&store, t, FileId(16), &rows).await?)];
    let first = [first[0].clone(), change(u, write_fragment(&store, u, FileId(17), &rows).await?)];
    commit_with(&store, &cat, &first, RoundRecord { round: 1, ..Default::default() }).await?;
    snapshot(&cat, &store, 1).await?;
    let recipe = fg_model::record::Recipe {
        table_id: t,
        column_name: "z".into(),
        op_key: fg_model::ids::Key([1; 16]),
        job: None,
        defined: crate::catalog::now(),
        args: Default::default(),
        recipe: fg_model::ids::Key([2; 16]),
        removed: None,
    };
    let (edits, more) = (
        vec![(t, CatalogEdit::Recipe(recipe))],
        [change(u, write_fragment(&store, u, FileId(18), &rows).await?)],
    );
    commit_with(&store, &cat, &more, RoundRecord { round: 2, edits, ..Default::default() }).await?;
    let head = cat.head_row(t).await?.map(|h| (h.version, h.lance));
    assert_eq!(head, Some((2, 1)), "t's version moves; its Lance version, with no manifest to write, stays");
    let back = Catalog::open(restore(&store, s.dir.path()).await?.unwrap().to_str().unwrap()).await?;
    reconcile(&store, &back).await?;
    let names: Vec<String> = back.recipes(t).await?.into_iter().map(|r| r.column_name).collect();
    assert_eq!(names, ["z"], "t's recipe is replayed from u's manifest");
    Ok(())
}
