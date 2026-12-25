//! The value index: inline hits, L0 carried in result packs, lost chunks,
//! and compaction into shards with lazily read footers.
use super::{ValueEntry, ValueIndex, value_segments};
use crate::Owner;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;
use tl_core::{Result, digest};
use tl_storage::Local;

fn open() -> Result<(tempfile::TempDir, Owner<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects)?;
    Ok((dir, owner))
}

fn files(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    entries.flatten().map(|e| if e.path().is_dir() { files(&e.path()) } else { 1 }).sum()
}

fn entry(i: usize, value: ArrayRef) -> ValueEntry {
    let output = RecordBatch::try_from_iter([("value", value)]).unwrap();
    ValueEntry { arg_digest: digest("arg", [i.to_le_bytes()]), key_bytes: i.to_le_bytes().to_vec(), output }
}

fn query(i: usize) -> (String, Vec<u8>) {
    (digest("arg", [i.to_le_bytes()]), i.to_le_bytes().to_vec())
}

#[tokio::test]
async fn small_results_hit_inline_without_any_object() -> Result<()> {
    let (dir, owner) = open()?;
    let index = ValueIndex::new(owner.clone());
    index.record_all("op", &[entry(1, Arc::new(Int64Array::from(vec![Some(7)])))]).await?;
    owner.flush_values().await?;
    assert_eq!(files(&dir.path().join("objects")), 0, "inline rows need no object");
    let mut wrong = query(1);
    wrong.1.push(0);
    let found = index.probe_all("op", &[query(1), wrong, query(2)]).await?;
    let value = found[0].as_ref().expect("inline hit");
    assert_eq!(value.column(0).as_ref(), &Int64Array::from(vec![7]) as &dyn arrow_array::Array);
    assert!(found[1].is_none() && found[2].is_none(), "exact key bytes are verified");
    Ok(())
}

#[tokio::test]
async fn paying_probes_compact_segments_into_footed_shards() -> Result<()> {
    let (_dir, owner) = open()?;
    let index = ValueIndex::new(owner.clone());
    let long = |i: usize| format!("{i:0>40}");
    for i in 0..=super::SEGMENTS {
        if i > 0 {
            assert!(index.probe_all("op", &[query(i - 1)]).await?[0].is_some());
        }
        let value = long(i);
        index.record_all("op", &[entry(i, Arc::new(StringArray::from(vec![value.as_str()])))]).await?;
        owner.flush_values().await?;
    }
    index.maintain("op").await?;
    let segments = owner.read(|tx, _| value_segments(tx, "op"))?;
    assert!(segments.len() <= 16, "{} segments", segments.len());
    assert!(segments.iter().all(|s| s.footer.is_some() && s.directory.is_empty()));
    let all: Vec<_> = (0..=super::SEGMENTS).map(query).collect();
    let found = ValueIndex::new(owner.clone()).probe_all("op", &all).await?;
    for (i, hit) in found.iter().enumerate() {
        let column = hit.as_ref().expect("hit after compaction").column(0).clone();
        assert_eq!(column.as_ref(), &StringArray::from(vec![long(i)]) as &dyn arrow_array::Array);
    }
    Ok(())
}

#[test]
fn inline_strings_round_trip_with_schema_metadata() {
    use arrow_schema::{DataType, Field, Schema};
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("tl.sample".to_string(), "1".to_string());
    let schema =
        Arc::new(Schema::new_with_metadata(vec![Field::new("value", DataType::Utf8, false)], metadata));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["CAT"]))]).unwrap();
    let bytes = super::inline::encode(&batch).expect("fits inline");
    let stored = super::inline::schema(&super::inline::schema_bytes(&schema).unwrap()).expect("schema");
    assert_eq!(super::inline::decode(&stored, &bytes).expect("decodes"), batch);
}

#[tokio::test]
async fn a_large_flush_splits_into_bounded_segment_records() -> Result<()> {
    let (_dir, owner) = open()?;
    let index = ValueIndex::new(owner.clone());
    // Enough rows and inline results to exceed one catalog record's limit
    // if they shared a record.
    let n = 40_000;
    let entries: Vec<_> = (0..n).map(|i| entry(i, Arc::new(Int64Array::from(vec![i as i64])))).collect();
    index.record_all("op", &entries).await?;
    owner.flush_values().await?;
    let segments = owner.read(|tx, _| value_segments(tx, "op"))?;
    assert!(segments.len() > 1, "{} segments", segments.len());
    for segment in &segments {
        assert!(tl_db::encode(segment)?.len() < 512 << 10);
    }
    let probe: Vec<_> = [0, n / 2, n - 1].into_iter().map(query).collect();
    let found = ValueIndex::new(owner.clone()).probe_all("op", &probe).await?;
    assert!(found.iter().all(Option::is_some));
    Ok(())
}

#[tokio::test]
async fn measured_cost_is_remembered_outside_segment_listings() -> Result<()> {
    let (_dir, owner) = open()?;
    let index = ValueIndex::new(owner.clone());
    assert_eq!(tl_pack::ValueLookup::measured(&index, "op").await?, None);
    tl_pack::ValueLookup::remember(&index, "op", 75_000).await?;
    assert_eq!(tl_pack::ValueLookup::measured(&ValueIndex::new(owner.clone()), "op").await?, Some(75_000));
    assert!(owner.read(|tx, _| value_segments(tx, "op"))?.is_empty());
    Ok(())
}

/// Whoever asks for older answers next must not take them for this key.
#[tokio::test]
async fn an_entry_that_was_lost_differs_from_one_that_never_was() -> Result<()> {
    let (_dir, owner) = open()?;
    let index = ValueIndex::new(owner.clone());
    let text = |n: usize| -> ArrayRef { Arc::new(StringArray::from(vec!["x".repeat(n)])) };
    let lost = |found: &Option<RecordBatch>| found.as_ref().is_some_and(|batch| batch.num_rows() == 0);
    let large = [entry(1, text(100)), entry(2, text(super::entries::MAX_RESULT + 1))];
    tl_pack::ValueLookup::commit(&index, "op", &large).await?;
    let found = index.probe_all("op", &[query(1), query(2), query(3)]).await?;
    assert_eq!(found[0].as_ref().map(RecordBatch::num_rows), Some(1), "a commit needs no flush");
    assert!(lost(&found[1]) && found[2].is_none());

    // A segment whose object is not there.
    let level = super::level("gone", &[entry(5, text(100))]).unwrap();
    for (segment, _) in super::ValueSegment::build_all(&level.rows, level.inline, level.schema, false)? {
        owner.register_values(vec![("gone".into(), segment)])?;
    }
    let found = index.probe_all("gone", &[query(4), query(5)]).await?;
    assert!(found[0].is_none() && lost(&found[1]));

    // Dropped segments leave no trace of their keys.
    owner.write(|tx, _| super::records::trim(tx, "op", 0))?;
    let found = index.probe_all("op", &[query(1), query(3)]).await?;
    assert!(found.iter().all(lost));
    assert!(index.probe_all("other", &[query(1)]).await?[0].is_none());
    Ok(())
}
