use super::*;
use arrow_array::{Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::Schema;
use tl_graph::{Arg, Delivery, Projection};

fn call(scope: InvocationScope) -> CallSpec {
    let value = Projection::Slot("group:0.x".into());
    let arg = Arg::Input { value, domain: "group:0".into(), delivery: Delivery::List };
    CallSpec { scope, args: Map::from([("pos:0".into(), arg)]), ..Default::default() }
}

fn scopes(scope: InvocationScope, keys: Option<ArrayRef>, values: ArrayRef) -> Scopes {
    let options = RecordBatchOptions::new().with_row_count(Some(values.len()));
    let length = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
    let column = |array| RecordBatch::try_from_iter([("v", array)]).unwrap();
    let mut batches = Map::from([("group:0".into(), length), ("group:0.x".into(), column(values))]);
    if let Some(keys) = keys {
        batches.insert(CallSpec::group_slot("group:0", 0), column(keys));
    }
    Scopes::of(&call(scope), &[&"group:0".to_owned()], &batches).unwrap()
}

fn ints(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn encoded(column: ArrayRef) -> Vec<u8> {
    let mut out = Vec::new();
    key(&[column], 0, &mut out).unwrap();
    out
}

#[test]
fn a_group_changes_with_its_rows_and_their_order_only() {
    let keyed = InvocationScope::Keyed { keys: 1 };
    let names = |values: &[&str]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
    let before = scopes(keyed, Some(names(&["a", "b", "a", "c"])), ints(&[1, 2, 3, 4]));
    // Another group came first, `b` moved away from `a`, and `c` lost its row.
    let now = scopes(keyed, Some(names(&["d", "a", "a", "b"])), ints(&[9, 1, 3, 2]));
    let same = |now: &Scopes, name| now.same(&before, &encoded(names(&[name])), 0);
    assert!(same(&now, "a") && same(&now, "b") && !same(&now, "c") && !same(&now, "d"));
    let swapped = scopes(keyed, Some(names(&["a", "b", "a"])), ints(&[3, 2, 1]));
    assert!(!same(&swapped, "a") && same(&swapped, "b"));
    let longer = scopes(keyed, Some(names(&["a", "a", "a"])), ints(&[1, 3, 3]));
    assert!(!same(&longer, "a"));
    let order = before.ordinals();
    assert_eq!(order[&(encoded(names(&["c"])).as_slice(), 0)], 2);
}

#[test]
fn a_window_changes_with_its_own_rows() {
    let windows = InvocationScope::Window { keys: 0, count: 2 };
    let before = scopes(windows, None, ints(&[1, 2, 3, 4, 5]));
    let edited = scopes(windows, None, ints(&[1, 2, 3, 9, 5]));
    assert_eq!([0, 1, 2].map(|w| edited.same(&before, &[], w)), [true, false, true]);
    let appended = scopes(windows, None, ints(&[1, 2, 3, 4, 5, 6, 7]));
    assert_eq!([0, 1, 2, 3].map(|w| appended.same(&before, &[], w)), [true, true, false, false]);
    assert_eq!(before.ordinals().len(), 3);
}

#[test]
fn windows_of_one_key_are_numbered_apart() {
    let windows = InvocationScope::Window { keys: 1, count: 2 };
    let before = scopes(windows, Some(ints(&[7, 8, 7, 7])), ints(&[1, 2, 3, 4]));
    let order = before.ordinals();
    let (seven, eight) = (encoded(ints(&[7])), encoded(ints(&[8])));
    assert_eq!([(&seven, 0), (&seven, 1), (&eight, 0)].map(|(k, w)| order[&(k.as_slice(), w)]), [0, 1, 2]);
    let now = scopes(windows, Some(ints(&[7, 8, 7, 7])), ints(&[1, 2, 3, 5]));
    assert!(now.same(&before, &seven, 0) && !now.same(&before, &seven, 1) && now.same(&before, &eight, 0));
}

#[test]
fn a_group_changes_with_the_sign_of_a_zero_key() {
    // Both zeros are one key, but the result carries the first one's bits.
    let keyed = InvocationScope::Keyed { keys: 1 };
    let zero = |x: f64| -> ArrayRef { Arc::new(Float64Array::from(vec![x])) };
    let before = scopes(keyed, Some(zero(0.0)), ints(&[1]));
    let now = scopes(keyed, Some(zero(-0.0)), ints(&[1]));
    assert!(!now.same(&before, &encoded(zero(0.0)), 0));
}
