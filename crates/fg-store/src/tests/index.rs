use super::*;
use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
use fg_testkit::TempStore;
use object_store::path::Path;
use std::sync::Arc;

#[test]
fn index_keys_order_for_eq_in_and_ranges() -> Result<()> {
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, 3, i64::MAX]));
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![f64::NEG_INFINITY, -2.5, -0.0, 0.0, 1e-9, 7.0]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["", "a", "abcdefgh1", "abcdefgh2", "b"]));
    for col in [&ints, &floats, &text] {
        let keys: Vec<Key> = index_keys(col.as_ref())?.into_iter().flatten().collect();
        assert!(keys.windows(2).all(|w| w[0].0[..8] <= w[1].0[..8]), "{col:?}: prefixes sort as values");
        assert_eq!(index_keys(&col.slice(1, 1))?[0], Some(keys[1]), "a literal probes the same key");
    }
    let keys = index_keys(text.as_ref())?;
    assert_eq!(keys[2].unwrap().0[..8], keys[3].unwrap().0[..8], "a shared prefix");
    assert_ne!(keys[2], keys[3], "the hash tells them apart");
    assert_eq!(index_keys(&Int64Array::from(vec![None, Some(i64::MIN)]))?[0], None, "nulls are not indexed");
    Ok(())
}

#[tokio::test]
async fn a_run_finds_the_rows_of_each_value() -> Result<()> {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let col = Int64Array::from(vec![Some(5), Some(7), Some(5), None, Some(9), Some(5)]);
    let (tail, start) = encode(&[(&col, &[0, 1, 2, 3, 4, 5])], FileId(3))?;
    let path = Path::from("f3.lance");
    store.put(&path, [b"rows".as_slice(), &tail].concat().into()).await?;
    let run = Run { path, tail: 4 + start as u64..4 + tail.len() as u64 };
    let key = |v: i64| index_keys(&Int64Array::from(vec![v])).map(|k| k[0].unwrap());
    assert_eq!(find(&store, &run, &[key(5)?]).await?, [0, 2, 5], "postings of a repeated value");
    assert_eq!(find(&store, &run, &[key(7)?, key(9)?, key(8)?]).await?, [1, 4], "IN: inline rows");
    let one = |v: i64| Int64Array::from(vec![v]);
    let (lo, hi) = bounds(Some(&one(6)), Some(&one(9)))?;
    assert_eq!(range(&store, &run, lo, hi).await?, [1, 4], "a range: 6 ..= 9");
    let (lo, hi) = bounds(None, Some(&one(5)))?;
    assert_eq!(range(&store, &run, lo, hi).await?, [0, 2, 5], "an open range: ..= 5, with postings");
    Ok(())
}
