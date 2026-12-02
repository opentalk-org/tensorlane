use super::*;
use fg_model::ids::FileId;
use fg_model::ids::TableId;
use fg_model::record::{File, Time};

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

#[test]
fn a_cell_reads_its_fragment_and_the_current_runs_of_its_inputs() {
    let run = |id: u64, column: &str, op: u8| File {
        table_id: TableId(1),
        id: FileId(id),
        fragment: FileId(1),
        column_name: Some(column.into()),
        op_key: Some(Key([op; 16])),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: 0,
        tail_end: 0,
        size: 0,
        retired: None,
        extra: String::new(),
        span: String::new(),
    };
    let mut b = recipe("b", 3, false);
    b.args = Args(vec!["a".into(), "x".into()]);
    let recipes = [recipe("a", 2, false), b];
    // The files live at the version read: a's runs 7 and 5 of the current key, 6 of an old one; b's own 8.
    let files = [run(7, "a", 2), run(5, "a", 2), run(6, "a", 1), run(8, "b", 3)];
    assert_eq!(reads("b", FileId(1), &recipes, &files), "f1,c5,c7");
    assert_eq!(reads("a", FileId(1), &recipes, &files), "f1", "a reads only data columns");
}
