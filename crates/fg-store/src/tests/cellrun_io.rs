use super::*;
use crate::catalog::Catalog;
use crate::commit::{Change, commit};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use fg_model::ids::{Domain, Pos};
use fg_testkit::TempStore;

fn key(i: u32) -> Key {
    Key::derive(Domain::Cell, &[&i.to_le_bytes()])
}

fn ints(v: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(v))
}

#[test]
fn writer_flushes_per_fragment_per_round_or_32mib() -> Result<()> {
    let mut w = CellWriter::new("y", key(0));
    let k: Vec<Key> = (0..4).map(key).collect();
    assert!(w.push(FileId(16), &[0, 1], &k[..2], &[], ints([1, 2]))?.is_none());
    assert!(w.push(FileId(17), &[0], &k[..1], &[], ints([3]))?.is_none());
    assert!(w.push(FileId(16), &[2, 3], &k[2..], &[3], ints([4, 0]))?.is_none());
    let runs: Vec<_> = w.round()?.into_iter().map(|r| (r.fragment, r.offsets, r.failed)).collect();
    assert_eq!(runs, [(FileId(16), vec![0, 1, 2, 3], vec![3]), (FileId(17), vec![0], vec![])]);
    assert!(w.round()?.is_empty(), "a round flushes everything");
    let null = arrow_array::new_null_array(&arrow_schema::DataType::Null, 1); // a slice whose rows all failed
    assert!(
        w.push(FileId(19), &[0], &k[..1], &[0], null)?
            .or(w.push(FileId(19), &[1], &k[1..2], &[], ints([5]))?)
            .is_none()
    );
    assert_eq!(w.round()?[0].values.data_type(), ints([]).data_type(), "nulls take the fragment's type");
    // 32 MiB of one fragment's cells flush before the round ends; sustained bulk writes adaptively
    // double the flush threshold (32 -> 64 -> 128 -> 256 MiB) to reduce S3 PUTs & catalog entries.
    let n = FLUSH_BYTES / 8;
    let offsets: Vec<u32> = (0..n as u32).collect();
    assert_eq!(w.flush_threshold(), FLUSH_BYTES);
    let big = w.push(FileId(18), &offsets, &vec![key(9); n], &[], ints(0..n as i64))?;
    assert_eq!(big.map(|r| r.offsets.len()), Some(n));
    assert_eq!(w.flush_threshold(), FLUSH_BYTES * 2);
    // Second 32 MiB push buffers instead of flushing immediately; a second 32 MiB (64 MiB total) flushes.
    assert!(w.push(FileId(18), &offsets, &vec![key(9); n], &[], ints(0..n as i64))?.is_none());
    let big2 = w.push(FileId(18), &offsets, &vec![key(9); n], &[], ints(0..n as i64))?;
    assert_eq!(big2.map(|r| r.offsets.len()), Some(n * 2));
    assert_eq!(w.flush_threshold(), FLUSH_BYTES * 4);
    Ok(())
}

/// A table whose fragment 16 holds three rows; `.0` keeps the store root alive.
struct Env(#[allow(dead_code)] TempStore, Store, Catalog, TableId);

impl Env {
    async fn new() -> Result<Env> {
        let s = TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
        let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
        let t = catalog.create_table("t").await?;
        let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1]), Pos(vec![2])]));
        let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", ints(0..3))])?;
        let e = Env(s, store, catalog, t);
        e.commit(crate::tables::write_fragment(&e.1, t, FileId(16), &rows).await?).await?;
        Ok(e)
    }

    async fn commit(&self, f: FileRef) -> Result<()> {
        let (table, files, deletes, job) = (self.3, vec![f], vec![], None);
        commit(&self.1, &self.2, &[Change { table, files, deletes, job }]).await
    }

    /// Writes and commits run `id` of cells under `op` at `offsets`, `failed` failing.
    async fn cells(&self, id: u64, op: u32, offsets: &[u32], failed: &[u32]) -> Result<FileRef> {
        self.marked(id, op, (offsets, failed), false).await
    }

    /// `cells`, the lease saying whether it completes the fragment (`whole`).
    async fn marked(
        &self,
        id: u64,
        op: u32,
        (offsets, failed): (&[u32], &[u32]),
        whole: bool,
    ) -> Result<FileRef> {
        let run = CellRun {
            fragment: FileId(16),
            column: "y".into(),
            op_key: key(op),
            recipe: Default::default(),
            offsets: offsets.to_vec(),
            keys: offsets.iter().map(|o| key(100 + o)).collect(),
            failed: failed.to_vec(),
            values: ints(offsets.iter().map(|&o| o as i64 * 10)),
            value_meta: Default::default(),
        };
        let mut f = write(&self.1, self.3, FileId(id), &run).await?;
        if let FileKind::Cells { whole: w, .. } = &mut f.kind {
            *w = whole;
        }
        self.commit(f.clone()).await?;
        Ok(f)
    }

    async fn covered(&self) -> Vec<(String, Key)> {
        let rows = self.2.coverage(self.3).await.unwrap().into_iter();
        rows.map(|c| (c.column_name, c.op_key)).collect()
    }
}

#[tokio::test]
async fn failed_rows_set_the_bitmap_not_values() -> Result<()> {
    let e = Env::new().await?;
    e.2.set_recipe(e.3, "y", key(1), &Default::default()).await?;
    e.cells(20, 1, &[0, 1, 2], &[1]).await?;
    let files = e.2.files(e.3, e.2.head(e.3).await?.unwrap()).await?;
    let back = read(&e.1, files.iter().find(|f| f.id == FileId(20)).unwrap()).await?;
    assert_eq!(back.failed, [1]);
    assert_eq!(cell(&[back], RowAddr::new(FileId(16), 1), key(1)), Some((0, 1)), "it has an entry");
    let count = crate::sql::query(&e.1, &e.2, "SELECT count(*) FROM t").await?;
    assert_eq!(count[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
    let y = crate::sql::query(&e.1, &e.2, "SELECT y FROM t").await?;
    let y = y[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(y.iter().collect::<Vec<_>>(), [Some(0), None, Some(20)], "it reads as null");
    Ok(())
}

#[tokio::test]
async fn coverage_rules() -> Result<()> {
    let e = Env::new().await?;
    e.cells(20, 1, &[0, 1], &[]).await?;
    assert!(e.covered().await.is_empty(), "a row without a cell keeps it open");
    e.cells(21, 1, &[0, 1, 2], &[2]).await?;
    assert!(e.covered().await.is_empty(), "a failed row keeps it open");
    e.cells(22, 1, &[0, 1, 2], &[]).await?;
    assert_eq!(e.covered().await, [("y".into(), key(1))]);
    e.cells(23, 2, &[0], &[]).await?;
    let other = "another op's cells do not disturb it";
    assert_eq!(e.covered().await, [("y".into(), key(1))], "{other}");
    e.2.drop_coverage(e.3, "y").await?;
    assert!(e.covered().await.is_empty(), "a dropped column loses it");
    let f = e.cells(24, 1, &[0, 1, 2], &[]).await?;
    let sampled = coverage(e.3, &f, 3, key(1), Some("sample(0.1, seed=7)")).unwrap();
    let provenance = (sampled.files_read.as_str(), sampled.sample.as_deref());
    assert_eq!(provenance, ("f16", Some("sample(0.1, seed=7)")));
    let mut read = f.clone();
    if let FileKind::Cells { recipe, .. } = &mut read.kind {
        *recipe = Some(key(9)); // its writer read a stream (K19)
    }
    assert_eq!(coverage(e.3, &read, 3, key(1), None).unwrap().recipe, key(9), "the recipe as read");
    Ok(())
}

#[tokio::test]
async fn a_fragment_split_over_runs_is_covered_by_the_run_its_lease_marks_whole() -> Result<()> {
    let e = Env::new().await?;
    e.cells(20, 1, &[0, 1], &[]).await?;
    assert!(e.covered().await.is_empty(), "an unmarked part of the fragment");
    e.marked(21, 1, (&[2], &[2]), true).await?;
    assert!(e.covered().await.is_empty(), "a marked run with a failed cell");
    e.marked(22, 1, (&[2], &[]), true).await?;
    assert_eq!(e.covered().await, [("y".into(), key(1))], "the marked last run covers it");
    Ok(())
}

#[tokio::test]
async fn hits_reference_their_values_in_any_tables_run() -> Result<()> {
    let e = Env::new().await?;
    let source = e.cells(20, 1, &[0, 1, 2], &[]).await?;
    // Table u's run on its fragment 30 computes row 0 and references rows 1 and 2 of t's run 20.
    let u = e.2.create_table("u").await?;
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["p", "q", "r"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1]), Pos(vec![2])]));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", ints(0..3))])?;
    let fragment = crate::tables::write_fragment(&e.1, u, FileId(30), &rows).await?;
    let run = CellRun {
        fragment: FileId(30),
        column: "y".into(),
        op_key: key(1),
        recipe: Default::default(),
        offsets: vec![0, 1, 2],
        keys: vec![key(7), key(101), key(102)],
        failed: vec![],
        values: ints([7, 0, 0]),
        value_meta: Default::default(),
    };
    let at = |row| Ref { table: e.3, file: FileId(20), row };
    let f = write_with_refs(&e.1, u, FileId(31), &run, &[(1, at(1)), (2, at(2))]).await?;
    let (table, files, deletes, job) = (u, vec![fragment, f.clone()], vec![], None);
    e.2.set_recipe(u, "y", key(1), &Default::default()).await?;
    commit(&e.1, &e.2, &[Change { table, files, deletes, job }]).await?;
    let y = crate::sql::query(&e.1, &e.2, "SELECT y FROM u ORDER BY _pos").await?;
    let y = y[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(y.values(), &[7, 10, 20], "hits read t's values");
    assert_eq!(e.2.coverage(u).await?.len(), 1, "hits count toward coverage");
    let stored = crate::tables::read_file(&e.1, &f.path, 0, lance_io::ReadBatchParams::RangeFull).await?;
    assert_eq!(stored.column_by_name("y").unwrap().null_count(), 2, "u's run stores no hit value");
    let probed = crate::keymap::probe(&e.1, &[&f, &source], &[key(7), key(101)]).await?;
    let files: Vec<_> = probed.iter().map(|l| l.map(|l| l.file.0)).collect();
    assert_eq!(files, [Some(31), Some(20)], "a hit key stays served by the run that holds its value");
    Ok(())
}

#[tokio::test]
async fn a_small_file_of_known_size_is_read_whole_in_one_get() -> Result<()> {
    let e = Env::new().await?;
    let f = e.cells(20, 1, &(0..500).collect::<Vec<u32>>(), &[]).await?; // over 4 KiB, under 64 KiB
    e.0.faults.take_requests();
    let all = lance_io::ReadBatchParams::RangeFull;
    assert_eq!(crate::tables::read_file(&e.1, &f.path, f.size, all).await?.num_rows(), 500);
    let gets: Vec<_> = e.0.faults.take_requests().into_iter().map(|r| r.range).collect();
    let all = std::ops::Range { start: 0, end: f.size }; // one GET: `[0..n]` reads as a mistake to clippy
    assert_eq!(gets, [all], "Lance alone GETs the tail, then each column's pages");
    Ok(())
}

#[tokio::test]
async fn runs_that_complete_a_fragment_together_cover_it() -> Result<()> {
    let e = Env::new().await?;
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values((0..6).map(|i| format!("r{i}"))));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&(3..9).map(|i| Pos(vec![i])).collect::<Vec<_>>()));
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", ints(0..6))])?;
    e.commit(crate::tables::write_fragment(&e.1, e.3, FileId(17), &rows).await?).await?; // 6 rows
    let covered = async || e.2.coverage(e.3).await.unwrap().iter().any(|c| c.fragment == FileId(17));
    for (id, at) in [(20, 0..3), (21, 3..5), (22, 1..3), (23, 5..6)] {
        let (fragment, column, op_key, recipe) = (FileId(17), "y".into(), key(1), Default::default());
        let (keys, values) = (at.clone().map(|o| key(100 + o)).collect(), ints(at.clone().map(i64::from)));
        let (offsets, failed, value_meta) = (at.collect(), vec![], Default::default());
        let run = CellRun { fragment, column, op_key, recipe, offsets, keys, failed, values, value_meta };
        assert!(!covered().await, "run {id}: 3 + 2 rows, then 2 more overlapping, hold 5 of 6");
        e.commit(write(&e.1, e.3, FileId(id), &run).await?).await?; // a lease's round each
    }
    assert!(covered().await, "the run completing the fragment's cells covers it, in its round");
    Ok(())
}

#[tokio::test]
async fn zstd_compresses_large_text_columns_automatically() -> Result<()> {
    let e = Env::new().await?;
    let n = 2_000usize;
    let words = [
        "the",
        "quick",
        "brown",
        "fox",
        "jumps",
        "over",
        "lazy",
        "dog",
        "streaming",
        "dataflow",
        "pipeline",
        "dataset",
        "parquet",
        "column",
        "vector",
        "model",
        "alpha",
        "beta",
        "gamma",
        "delta",
        "network",
        "storage",
        "kernel",
        "memory",
    ];
    let texts: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(|i| {
        let mut s = format!("doc-{i:06} ");
        let mut x = (i as u64).wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        for _ in 0..220 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            s.push_str(words[((x >> 33) as usize) % words.len()]);
            s.push(' ');
        }
        s
    })));
    let batch = RecordBatch::try_from_iter([("text", texts.clone())])?;
    let path = crate::tables::file_path(&e.1, e.3, "f99");
    let (_, size) = write_lance(&e.1, path.clone(), &batch, &[]).await?;
    let raw = texts.get_array_memory_size() as u64;
    assert!(
        size < raw / 2,
        "expected automatic zstd compression on large varied text column: wrote {size} B vs raw {raw} B"
    );
    let back = crate::tables::read_file(&e.1, &path, size, lance_io::ReadBatchParams::RangeFull).await?;
    assert_eq!(back.num_rows(), n);
    assert_eq!(back.column(0).as_string::<i32>().value(0), texts.as_string::<i32>().value(0));
    assert_eq!(back.column(0).as_string::<i32>().value(n - 1), texts.as_string::<i32>().value(n - 1));
    Ok(())
}
