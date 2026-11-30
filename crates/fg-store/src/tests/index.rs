use super::*;
use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
use std::sync::Arc;

#[test]
fn index_keys_order_for_eq_in_and_ranges() -> Result<()> {
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, 3, i64::MAX]));
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![f64::NEG_INFINITY, -2.5, -0.0, 0.0, 1e-9, 7.0]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["", "a", "abcdefgh1", "abcdefgh2", "b"]));
    for col in [&ints, &floats, &text] {
        let keys = index_keys(col.as_ref())?;
        let prefix = |k: &Key| k.0[..8].to_vec();
        assert!(keys.windows(2).all(|w| prefix(&w[0]) <= prefix(&w[1])), "{col:?}: prefixes sort as values");
        assert_eq!(index_keys(&col.slice(1, 1))?[0], keys[1], "= and IN probe the same key");
    }
    let keys = index_keys(text.as_ref())?;
    assert_eq!(keys[2].0[..8], keys[3].0[..8], "a shared prefix");
    assert_ne!(keys[2], keys[3], "the hash tells them apart");
    let m = matches(text.as_ref(), &StringArray::from(vec!["abcdefgh2"]))?;
    assert_eq!(m.iter().flatten().filter(|b| *b).count(), 1, "the re-check keeps only the equal row");
    let r = range(&Int64Array::from(vec![-1]), &Int64Array::from(vec![3]))?;
    let inside: Vec<bool> = index_keys(ints.as_ref())?.iter().map(|k| r.contains(k)).collect();
    assert_eq!(inside, [false, true, true, true, false], "a range is the keys between two prefixes");
    assert!(index_keys(&arrow_array::new_null_array(&arrow_schema::DataType::Int32, 1)).is_ok());
    Ok(())
}
