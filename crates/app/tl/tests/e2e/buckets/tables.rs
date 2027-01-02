//! Some tables of a branch, or some rows of one, with the code behind them.
use super::*;
use crate::code::files;

/// What is in the file of the table `checkpoints`, often.
const MARK: &str = "checkpoint!!";
const METRICS: &str = "SELECT step, loss FROM \"q.tlane:metrics\" ORDER BY step";

/// Publish the branch `exp/v1`, whose second table has a large file. Returns the source of it.
fn trained(accounts: &Accounts) -> crate::code::Files {
    let file = "Y2hlY2twb2ludCEh".repeat(8192);
    let source = format!(
        "type Checkpoint {{ id: int, file: blob }}\n\
         let metrics = [{{ step: 1, loss: 9 }}, {{ step: 200, loss: 3 }}]\n\
         let checkpoints: Checkpoint = [{{ id: 1, file: \"{file}\" }}]\n"
    );
    accounts.desk.write("q.tlane", &source);
    accounts.desk.write("notes/read me.txt", "not committed\n");
    accounts.desk.tl("check --codegen").ok();
    let before = files(accounts.desk.root());
    accounts.desk.run("q.tlane --branch exp/v1");
    for name in ["a", "b"] {
        accounts.here(&format!("--store bucket:{name} branch"), &[]).ok();
    }
    before
}

fn has_mark(data: &[u8]) -> bool {
    data.windows(MARK.len()).any(|part| part == MARK.as_bytes())
}

/// Packs and blobs of the local store with the large file.
fn heavy(root: &Path) -> Vec<String> {
    let store = files(&root.join(".tensorlane"));
    store.into_iter().filter(|(_, data)| has_mark(data)).map(|(key, _)| key).collect()
}

fn metrics_only(accounts: &Accounts, bucket: &str, branch: &str) {
    let on = format!("--json --store bucket:{bucket} --branch {branch} sql");
    let rows = json!([{ "step": 1, "loss": 9 }, { "step": 200, "loss": 3 }]);
    assert_eq!(accounts.here(&on, &[METRICS]).json(), rows);
    let refused = accounts.here(&on, &["SELECT id FROM \"q.tlane:checkpoints\""]).failed();
    assert!(refused.contains("no table q.tlane:checkpoints"), "{refused}");
}

fn recovered(accounts: &Accounts, bucket: &str, branch: &str) -> crate::code::Files {
    let out = accounts.desk.folder().join(format!("{bucket}-{}", branch.replace('/', "-")));
    let line = format!("code {branch} --store bucket:{bucket} --out {}", out.display());
    accounts.tl(accounts.desk.folder(), &line, &[]).ok();
    files(&out)
}

#[test]
fn only_named_tables_reach_a_bucket_with_their_code() {
    let accounts = Accounts::new();
    let before = trained(&accounts);
    let heavy = heavy(accounts.desk.root());
    assert!(!heavy.is_empty(), "the file has an object that can be told apart");
    accounts.here("push exp/v1 --to bucket:a q.tlane:metrics", &[]).ok();
    // Between two buckets the same.
    accounts.tl(accounts.desk.folder(), "push bucket:a/exp/v1 --to bucket:b q.tlane", &[]).ok();
    for (name, s3) in [("a", &accounts.a), ("b", &accounts.b)] {
        metrics_only(&accounts, name, "exp/v1");
        for key in s3.keys() {
            assert!(!heavy.contains(&key) && !has_mark(&s3.get(&key)), "{name}: {key}");
        }
        assert_eq!(recovered(&accounts, name, "exp/v1"), before, "{name}");
    }

    accounts.here("push exp/v1 --to bucket:b q.tlane", &[]).ok();
    assert!(heavy.iter().any(|key| accounts.b.keys().contains(key)), "the whole file has both tables");
}

#[test]
fn tables_without_a_branch_are_of_the_selected_one() {
    let accounts = Accounts::new();
    trained(&accounts);
    accounts.desk.run("q.tlane");
    accounts.here("push --to bucket:a q.tlane:metrics", &[]).ok();
    metrics_only(&accounts, "a", "main");
    accounts.here("push --branch exp/v1 --to bucket:a ./q.tlane:metrics", &[]).ok();
    metrics_only(&accounts, "a", "exp/v1");
    accounts.here("push exp/v1 --to bucket:b ./q.tlane:metrics q.tlane:metrics", &[]).ok();
    metrics_only(&accounts, "b", "exp/v1");
}

#[test]
fn selected_rows_bring_their_code() {
    let accounts = Accounts::new();
    let before = trained(&accounts);
    let slice = "SELECT * FROM \"q.tlane:metrics\" WHERE step > 100";
    accounts.here("push exp/v1 --to bucket:a --slice", &[slice]).ok();
    let on = "--json --store bucket:a --branch exp/v1 sql";
    assert_eq!(accounts.here(on, &[METRICS]).json(), json!([{ "step": 200, "loss": 3 }]));
    assert_eq!(recovered(&accounts, "a", "exp/v1"), before);
}

#[test]
fn refused_tables_leave_a_bucket_as_it_was() {
    let accounts = Accounts::new();
    trained(&accounts);
    accounts.here("push exp/v1 --to bucket:a", &[]).ok();
    let (a, b) = (accounts.a.keys(), accounts.b.keys());
    let slice = "SELECT * FROM \"q.tlane:metrics\"";
    for (line, more, said) in [
        ("push exp/v1 --to bucket:b q.tlane:metrics q.tlane:none", vec![], "no table q.tlane:none"),
        ("push exp/v1 --to bucket:b none.tlane", vec![], "no table none.tlane"),
        ("push exp/v1 --to bucket:b q.tlane:metrics --slice", vec![slice], "cannot be used with"),
        ("push --to bucket:b q.tlane:metrics --slice", vec![slice], "cannot combine --slice"),
        ("push exp/v1 --to bucket:b q.tlane:metrics --branch other", vec![], "a branch keeps its name"),
        ("push bucket:a/exp/v1 --to bucket:a --branch s q.tlane:metrics", vec![], "within the same store"),
        ("push remote:alias/exp.tlane --to bucket:b", vec![], "a fetched branch has no data of its own"),
        ("push bucket:a/exp/v1 --to bucket:a_alias q.tlane:metrics", vec![], "within the same store"),
    ] {
        let refused = accounts.here(line, &more).failed();
        assert!(refused.contains(said), "{line}: {refused}");
    }
    assert_eq!((accounts.a.keys(), accounts.b.keys()), (a, b));
}
