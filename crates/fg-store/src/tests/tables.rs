use super::*;
use crate::catalog::Catalog;
use crate::commit::commit;
use arrow_array::{Int64Array, StringArray, cast::AsArray};
use fg_testkit::TempStore;
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::concat_batches;

struct Env(TempStore, Store, Catalog, TableId);

impl Env {
    async fn new() -> Env {
        let s = TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
        let t = catalog.create_table("t").await.unwrap();
        Env(s, store, catalog, t)
    }

    /// Writes fragment `id` of `t` with rows `ids` at `pos`, and `x` counting from 0.
    async fn write(&self, t: TableId, id: u64, ids: &[&str], pos: &[&[i64]]) -> Result<FileRef> {
        let id_column: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ids.len() as i64));
        let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| p_(p)).collect::<Vec<_>>()));
        let rows = RecordBatch::try_from_iter([("_id", id_column), ("_pos", pos), ("x", x)])?;
        write_fragment(&self.1, t, FileId(id), &rows).await
    }

    async fn put(&self, id: u64, ids: &[&str], pos: &[&[i64]]) -> Result<()> {
        self.commit(vec![self.write(self.3, id, ids, pos).await?], vec![]).await
    }

    async fn commit(&self, files: Vec<FileRef>, deletes: Vec<RowAddr>) -> Result<()> {
        commit(&self.1, &self.2, &[Change { table: self.3, files, deletes, job: None }]).await
    }
}

fn p_(v: &[i64]) -> Pos {
    Pos(v.to_vec())
}

#[tokio::test]
async fn scan_in_pos_order_across_fragments() -> Result<()> {
    let e = Env::new().await;
    // Children of rows of both fragments interleave across them.
    e.put(40, &["a0", "b0", "c"], &[&[1, 0], &[2, 0], &[3]]).await?;
    e.put(17, &["a1", "b1"], &[&[1, 1], &[2, 1]]).await?;
    let batches: Vec<RecordBatch> = scan(&e.1, &e.2, e.3).await?.try_collect().await?;
    let all = concat_batches(&batches[0].schema(), &batches)?;
    let ids: Vec<_> = all.column(0).as_string::<i32>().iter().flatten().collect();
    assert_eq!(ids, ["a0", "a1", "b0", "b1", "c"]);
    Ok(())
}

#[tokio::test]
async fn version_diff_deletes_carry_address_and_position() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a", "b", "c"], &[&[1, 0], &[1, 1], &[1, 2]]).await?;
    let from = e.2.head(e.3).await?.unwrap();
    let at = |offset| RowAddr::new(FileId(16), offset);
    e.commit(vec![], vec![at(2), at(0)]).await?;
    let to = e.2.head(e.3).await?.unwrap();
    let mut got = diff(&e.1, e.3, from, to).await?;
    got.sort_by_key(|d| d.0);
    assert_eq!(got, [(at(0), p_(&[1, 0])), (at(2), p_(&[1, 2]))]);
    assert!(diff(&e.1, e.3, to, to).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_failed_round_can_be_retried() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a"], &[&[1]]).await?;
    let u = e.2.create_table("u").await?;
    let round = [
        Change {
            table: e.3,
            files: vec![e.write(e.3, 17, &["b"], &[&[2]]).await?],
            deletes: vec![],
            job: None,
        },
        Change { table: u, files: vec![e.write(u, 16, &["c"], &[&[1]]).await?], deletes: vec![], job: None },
    ];
    // t's manifest and u's first (empty) one land; u's second does not.
    let second = format!("{}/_versions/{}.manifest", e.1.table_path(u), u64::MAX - 2);
    e.0.faults.inject(fg_testkit::Op::Put, &second, fg_testkit::Action::Deny);
    assert!(commit(&e.1, &e.2, &round).await.is_err());
    e.0.faults.clear(&second);
    commit(&e.1, &e.2, &round).await?;
    let q = "SELECT _id FROM t UNION ALL SELECT _id FROM u ORDER BY _id";
    let ids = crate::sql::query(&e.1, &e.2, q).await?;
    assert_eq!(ids[0].column(0).as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["a", "b", "c"]);
    Ok(())
}
