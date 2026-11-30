use super::*;
use crate::snapshot::{restore, snapshot};
use crate::tables::{Change, commit, write_fragment};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_model::formats::CellRun;
use fg_model::ids::{Key, Pos};
use std::sync::Arc;

#[tokio::test]
async fn reconcile_overwrites_lance_past_the_head() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let (t, k) = (cat.create_table("t").await?, Key([1; 16]));
    let (ids, pos): (ArrayRef, ArrayRef) =
        (Arc::new(StringArray::from(vec!["a"])), Arc::new(Pos::to_arrow(&[Pos(vec![7, 0])])));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let values = Arc::new(Int64Array::from(vec![1]));
    let run = CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: k,
        offsets: vec![0],
        keys: vec![k],
        failed: vec![],
        values,
    };
    let change = |t, file| [Change { table: t, files: vec![file], deletes: vec![], job: None }];
    let mut last = None;
    // Rounds 1, 2 and 4 append rows; round 3 is cell-only (no manifest, a round log).
    for round in 1..5u64 {
        let file = match round {
            3 => crate::cellrun_io::write(&store, t, FileId(20), &run).await?,
            _ => write_fragment(&store, t, FileId(15 + round), &rows).await?,
        };
        last = Some(file.path.clone());
        commit(&store, &cat, &change(t, file)).await?;
        let head = cat.head_row(t).await?.unwrap();
        if round == 3 {
            let files = cat.files(t, 3).await?.into_iter().filter(|f| f.version == 3).collect();
            let (kind, lance, rows, coverage) = (VersionKind::Edit, None, 0, vec![]);
            let advance =
                Advance { table: t, from: Some(2), to: 3, lance, kind, rows, job: None, files, coverage };
            log_round(&store, &RoundRecord { round, advances: vec![advance], ..Default::default() }).await?;
        } else {
            let path = manifest_path(&store, t, head.lance); // until S-data writes fg.round
            let mut m = read_manifest(store.lance(), &path, None).await.ctx("read")?;
            m.table_metadata.insert("fg.round".into(), round.to_string());
            write_manifest_file_to_path(store.lance(), &mut m, None, &path, None).await.ctx("tag")?;
        }
        snapshot(&cat, &store, 5 - round).await?; // only round 1's snapshot becomes the head
    }
    let late = cat.create_table("late").await?;
    commit(&store, &cat, &change(late, write_fragment(&store, late, FileId(30), &rows).await?)).await?;
    store.delete(vec![last.unwrap()]).await?;
    let back = Catalog::open(restore(&store, s.dir.path()).await?.unwrap().to_str().unwrap()).await?;
    assert_eq!(reconcile(&store, &back).await?, 2, "rounds 2 and 3 adopted, round 4 lost a file");
    assert_eq!(back.head_row(t).await?.map(|h| (h.version, h.lance)), Some((3, 2)));
    assert_eq!(back.files(t, 3).await?.iter().map(|f| f.id.0).collect::<Vec<_>>(), [16, 17, 20]);
    let next = async |c: &str| back.reserve(c, 1).await.unwrap().start;
    let counters = (next("files").await, next("rounds").await, next("tables").await, next("blocks/1").await);
    assert_eq!(counters, (31, 5, 3, 8), "no id the store holds is handed out again");
    let at = async |v| read_manifest(store.lance(), &manifest_path(&store, t, v), None).await.unwrap();
    assert_eq!(at(3).await.fragments, at(2).await.fragments, "version 3 rewritten with the head");
    assert_eq!(logs(&store).await?.into_keys().collect::<Vec<_>>(), [3], "kept until a snapshot holds it");
    Ok(())
}
