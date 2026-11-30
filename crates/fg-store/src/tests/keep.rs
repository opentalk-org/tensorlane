use super::*;
use fg_model::ids::TableId;
use fg_model::record::Time;

fn recipe(column: &str, op: u8, removed: bool) -> Recipe {
    Recipe {
        table_id: TableId(1),
        column_name: column.into(),
        op_key: Key([op; 16]),
        job: None,
        defined: Time(0),
        args: Default::default(),
        recipe: Key([op + 100; 16]),
        removed: removed.then_some(Time(1)),
    }
}

#[test]
fn keep_is_an_o1_key_set_alias() {
    let recipes = [recipe("y", 2, false), recipe("z", 3, false), recipe("gone", 4, true)];
    // One alias row: op 2 keeps op 1 (and lists itself, which adds nothing).
    let keeps = BTreeMap::from([(Key([2; 16]), vec![Key([1; 16]), Key([2; 16])])]);
    let got = mask(&recipes, &keeps);
    let want = [("y".to_owned(), vec![Key([2; 16]), Key([1; 16])]), ("z".to_owned(), vec![Key([3; 16])])];
    assert_eq!(got, want, "the new key first, so its cells win; a removed recipe shows nothing");
    assert_eq!(mask(&recipes, &BTreeMap::new())[0].1, [Key([2; 16])], "without keep, one key");
}
