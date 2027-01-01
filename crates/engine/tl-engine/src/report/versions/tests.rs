use super::*;

/// Commits by ID, parent, and the rows of the only table, each a second after the one before.
fn replaced(commits: &[(&str, Option<&str>, u64)], tips: &[&str], head: &str) -> Vec<(u64, Option<u64>)> {
    let mut walk = Walk::default();
    let target = TargetKey { node: tl_graph::LineageId("n".into()), port: None };
    for (second, (id, parent, rows)) in commits.iter().enumerate() {
        let commit = Arc::new(Commit {
            parent: parent.map(str::to_owned),
            created_ms: 1000 * second as u64,
            names: [("a.tlane:t".to_owned(), target.clone())].into(),
            tables: [(target.clone(), TableRoot { rows: *rows, ..TableRoot::default() })].into(),
            ..Commit::default()
        });
        walk.parents.insert((*id).to_owned(), (commit.created_ms, commit.parent.clone()));
        let keeper = tips.contains(id).then(|| Keeper { kind: "branch", name: (*id).to_owned() });
        walk.add(&(*id).to_owned(), &commit, &keeper.into_iter().collect(), *id == head).unwrap();
    }
    let tables = walk.finish();
    let [table] = &tables[..] else { panic!("one table has one name") };
    let mut found: Vec<_> = table.versions.iter().map(|found| (found.root.rows, found.replaced_ms)).collect();
    found.sort();
    found
}

#[test]
fn a_version_is_replaced_by_the_first_commit_without_it() {
    let line = [("a", None, 1), ("b", Some("a"), 1), ("c", Some("b"), 2), ("d", Some("c"), 3)];
    assert_eq!(replaced(&line, &["d"], "d"), [(1, Some(2000)), (2, Some(3000)), (3, None)]);
}

#[test]
fn the_last_time_that_a_version_was_replaced_counts() {
    // It came back once.
    let again = [("a", None, 1), ("b", Some("a"), 2), ("c", Some("b"), 1), ("d", Some("c"), 3)];
    assert_eq!(replaced(&again, &["d"], "d"), [(1, Some(3000)), (2, Some(2000)), (3, None)]);
    // Another branch had it for longer.
    let fork = [("a", None, 1), ("b", Some("a"), 2), ("c", Some("a"), 1), ("d", Some("c"), 3)];
    assert_eq!(replaced(&fork, &["b", "d"], "b"), [(1, Some(3000)), (2, None), (3, None)]);
    // It is still at the tip of one.
    assert_eq!(replaced(&fork[..3], &["b", "c"], "b"), [(1, None), (2, None)]);
}
