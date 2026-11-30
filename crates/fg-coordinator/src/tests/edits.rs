use super::*;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use std::sync::Arc;

/// `_id` and int columns.
fn rows(ids: &[&str], columns: &[(&str, &[i64])]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids));
    let cols = columns.iter().map(|(n, v)| (*n, Arc::new(Int64Array::from(v.to_vec())) as ArrayRef));
    RecordBatch::try_from_iter([("_id", id)].into_iter().chain(cols)).unwrap()
}

#[test]
fn edit_rules() {
    // A missing id fails before anything is written, so no version is made.
    let missing = found(&["a".into(), "b".into()], &rows(&["a"], &[("x", &[1])]));
    assert!(matches!(missing, Err(Error::NotFound(e)) if e.contains("\"b\"")));
    let nothing = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    assert!(matches!(found(&["b".into()], &nothing), Err(Error::NotFound(_))), "a scan that matched nothing");
    // An update needs a value; the columns it does not name keep theirs.
    let old = rows(&["a"], &[("x", &[1]), ("z", &[7])]);
    assert!(matches!(merge(&old, &rows(&["a"], &[])), Err(Error::Invalid(_))));
    let new = merge(&old, &rows(&["a"], &[("x", &[2])])).unwrap();
    assert_eq!(new, rows(&["a"], &[("x", &[2]), ("z", &[7])]));
    // A literal re-inserts from its first difference; an unchanged literal makes no version.
    let lit = |ids: &[&str], x: &[i64]| rows(ids, &[("x", x)]);
    let cases = [
        (lit(&["a", "b"], &[1, 2]), lit(&["a", "b"], &[1, 2]), None),
        (lit(&["a", "b", "c"], &[1, 2, 3]), lit(&["a", "b", "c"], &[1, 5, 3]), Some(1)),
        (lit(&["a", "b"], &[1, 2]), lit(&["a", "X", "b"], &[1, 9, 2]), Some(1)),
        (lit(&["a"], &[1]), lit(&["a", "b"], &[1, 2]), Some(1)),
        (lit(&["a", "b"], &[1, 2]), lit(&["a"], &[1]), Some(1)),
        (lit(&["a"], &[1]), rows(&["a"], &[("y", &[1])]), Some(0)),
    ];
    for (old, new, k) in cases {
        assert_eq!(first_difference(&old, &new), k, "{old:?} -> {new:?}");
    }
    // Carried cells are those of recipes whose argument columns did not change.
    let changed = changed(&old, 0, &new, 0);
    assert_eq!(changed, ["x".to_owned()].into());
    let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let (y, w, c) = (args(&["x"]), args(&["z"]), args(&[]));
    let recipes = [("y", &y[..]), ("w", &w[..]), ("c", &c[..])];
    assert_eq!(carried(recipes, &changed), ["w", "c"]);
}
