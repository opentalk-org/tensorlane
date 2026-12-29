use std::sync::Arc;

use tl_core::{Error, Hash};
use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig, ObjectRouter, Objects, Payload};
use tl_refs::{RefKeys, Refs};
use tl_tables::{CommitOutcome, HeadRef, Tables, encode_cbor, table_version};
use tl_types::{Commit, ReadSet};

use crate::support::*;

#[tokio::test(flavor = "multi_thread")]
async fn heads_advance_only_from_what_was_read() {
    let Fixture { objects, store, .. } = &fixture(0);
    let table = store.write_table(write(&keyed(), vec![rows(0..5, "a")])).await.unwrap();
    assert_eq!(store.resolve_head("main").await.unwrap().0, None);
    let first = commit([(target("t"), table.clone())], "run-1");
    let id = publish(store, objects, "main", first.clone()).await;
    let (head, state) = store.resolve_head("main").await.unwrap();
    assert_eq!(head.as_ref(), Some(&id));
    let stored = store.read_commit(0, &id).await.unwrap().unwrap();
    assert_eq!((&stored.tables, &stored.git), (&first.tables, &first.git));
    assert!(store.read_commit(0, &"0".repeat(64)).await.unwrap().is_none());

    let next = Commit { parent: head.clone(), created_ms: 7, ..first };
    let current = CommitOutcome::Conflict { current_head: head.clone() };
    let read_set = |expected_head, inputs: &[(&str, Hash)]| ReadSet {
        branch: "main".into(),
        expected_head,
        inputs: inputs.iter().map(|(name, version)| (target(name), version.clone())).collect(),
        ..ReadSet::default()
    };
    let token = state.token.as_ref();
    let version = table_version(&table).unwrap();
    for (token, stale) in [
        (None, read_set(head.clone(), &[])),
        (token, read_set(None, &[])),
        (token, read_set(head.clone(), &[("t", "older".into())])),
        (token, read_set(head.clone(), &[("t", version.clone()), ("gone", version.clone())])),
    ] {
        assert_eq!(store.commit_cas("main", token, &stale, &next).await.unwrap(), current);
    }
    assert!(store.commit_cas("other", token, &read_set(head.clone(), &[]), &next).await.is_err());
    let fresh = read_set(head, &[("t", version)]);
    let outcome = store.commit_cas("main", token, &fresh, &next).await.unwrap();
    let CommitOutcome::Published(second) = outcome else { panic!("{outcome:?}") };
    let retried = store.commit_cas("main", token, &fresh, &next).await.unwrap();
    assert_eq!(retried, CommitOutcome::Published(second.clone()), "the same commit again is a retry");
    let other = Commit { created_ms: 8, ..next };
    let outcome = store.commit_cas("main", token, &fresh, &other).await.unwrap();
    assert_eq!(outcome, CommitOutcome::Conflict { current_head: Some(second) });
}

#[tokio::test(flavor = "multi_thread")]
async fn publishing_keeps_protection_and_survives_races() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = tl_refs::ObjectRefs::new(objects.clone());
    let body = encode_cbor(&HeadRef { head: None, protected: true }).unwrap();
    assert!(refs.cas(&RefKeys::head("main"), None, Some(body.into())).await.unwrap());
    publish(store, objects, "main", commit([], "run-1")).await;
    let body = refs.get(&RefKeys::head("main")).await.unwrap().body.unwrap();
    assert!(tl_tables::decode_cbor::<HeadRef>(&body).unwrap().protected);

    let (head, state) = store.resolve_head("main").await.unwrap();
    let writers = (0..8).map(|i| {
        let (store, head, token) = (store.clone(), head.clone(), state.token.clone());
        tokio::spawn(async move {
            let next = Commit { parent: head.clone(), ..commit([], &format!("race-{i}")) };
            let read_set = ReadSet { branch: "main".into(), expected_head: head, ..ReadSet::default() };
            store.commit_cas("main", token.as_ref(), &read_set, &next).await.unwrap()
        })
    });
    let mut published = Vec::new();
    for writer in writers.collect::<Vec<_>>() {
        if let CommitOutcome::Published(id) = writer.await.unwrap() {
            published.push(id);
        }
    }
    assert_eq!(published.len(), 1);
    assert_eq!(store.resolve_head("main").await.unwrap().0, published.pop());
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_continue_the_head_they_were_read_at() {
    let Fixture { objects, store, .. } = &fixture(0);
    let first = publish(store, objects, "main", commit([], "run-1")).await;
    let (head, state) = store.resolve_head("main").await.unwrap();
    let read_set = |expected_head| ReadSet { branch: "main".into(), expected_head, ..ReadSet::default() };
    for parent in [None, Some("0".repeat(64))] {
        let next = Commit { parent, ..commit([], "run-2") };
        assert!(
            store.commit_cas("main", state.token.as_ref(), &read_set(head.clone()), &next).await.is_err()
        );
    }
    let orphan = Commit { parent: Some(first.clone()), ..commit([], "run-2") };
    let new = ReadSet { branch: "new".into(), ..ReadSet::default() };
    assert!(store.commit_cas("new", None, &new, &orphan).await.is_err());
    assert_eq!(store.resolve_head("main").await.unwrap().0, Some(first.clone()));
    // Whoever starts a branch from a version says so.
    assert!(store.start_branch("new", None, &new, &orphan, &"0".repeat(64)).await.is_err());
    let started = store.start_branch("new", None, &new, &orphan, &first).await.unwrap();
    let CommitOutcome::Published(id) = started else { panic!("{started:?}") };
    assert_eq!(store.resolve_head("new").await.unwrap().0, Some(id));
}

#[tokio::test(flavor = "multi_thread")]
async fn publishing_needs_the_input_files_that_were_read() {
    let Fixture { dir, store, .. } = &fixture(0);
    let config =
        LocalObjectsConfig { root: dir.path().join("inputs"), lock_dir: dir.path().join("input-locks") };
    let objects: Arc<dyn Objects> = Arc::new(LocalObjects::open(config).unwrap());
    let store = store.with_inputs(InputFiles::default().allow("", objects.clone()));
    let mut etags = tl_core::Map::new();
    for name in ["data/a", "data/b"] {
        etags.insert(name.to_owned(), objects.put(name, Payload::Bytes(noise(1, 10))).await.unwrap());
    }
    let read_set = |external_etags, expected_head| ReadSet {
        branch: "main".into(),
        expected_head,
        external_etags,
        ..ReadSet::default()
    };
    let first = commit([], "run-1");
    let outcome = store.commit_cas("main", None, &read_set(etags.clone(), None), &first).await.unwrap();
    let CommitOutcome::Published(head) = outcome else { panic!("{outcome:?}") };
    let state = store.resolve_head("main").await.unwrap().1;
    let next = Commit { parent: Some(head.clone()), ..commit([], "run-2") };
    objects.put("data/b", Payload::Bytes(noise(2, 10))).await.unwrap();
    let changed = etags.clone();
    objects.delete_batch(&["data/a".to_owned()]).await.unwrap();
    etags.remove("data/b");
    for etags in [changed, etags] {
        let read_set = read_set(etags, Some(head.clone()));
        let outcome = store.commit_cas("main", state.token.as_ref(), &read_set, &next).await;
        assert!(matches!(outcome, Err(Error::PlanStale)), "{outcome:?}");
    }
    assert_eq!(store.resolve_head("main").await.unwrap().0, Some(head));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_reads_no_commit_that_it_knows() {
    let Fixture { dir, objects, store } = &fixture(0);
    let table = store.write_table(write(&keyed(), vec![rows(0..5, "a")])).await.unwrap();
    let first = commit([(target("t"), table.clone())], "run-1");
    let id = publish(store, objects, "main", first.clone()).await;
    objects.take();
    let (head, state) = store.resolve_head("main").await.unwrap();
    assert_eq!((head.as_ref(), objects.take().gets), (Some(&id), 1), "the head is asked for again");
    assert_eq!(store.read_commit(0, &id).await.unwrap().unwrap().tables, first.tables);
    let inputs = [(target("t"), table_version(&table).unwrap())].into();
    let read_set =
        ReadSet { branch: "main".into(), expected_head: head.clone(), inputs, ..ReadSet::default() };
    let next = Commit { parent: head, ..first };
    let outcome = store.commit_cas("main", state.token.as_ref(), &read_set, &next).await.unwrap();
    assert!(matches!(outcome, CommitOutcome::Published(_)));
    // The only read is that of the fence, which every write of a ref has to pass.
    let Requests { gets, bytes, puts } = objects.take();
    assert_eq!((gets, bytes, puts), (1, 0, 2));

    let store = tables(dir, &ObjectRouter::new(objects.clone()), objects.clone(), 0);
    for gets in [1, 0] {
        store.read_commit(0, &id).await.unwrap().unwrap();
        assert_eq!(objects.take().gets, gets);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_over_replaces_exactly_the_head_it_knew() {
    let Fixture { objects, store, .. } = &fixture(0);
    let seed = publish(store, objects, "main", commit([], "seed")).await;
    publish(store, objects, "try", commit([], "old")).await;
    let known = store.resolve_head("try").await.unwrap().1.token;
    let newer = publish(store, objects, "try", commit([], "newer")).await;
    let read_set = ReadSet { branch: "try".into(), ..ReadSet::default() };
    let next = Commit { parent: Some(seed.clone()), ..commit([], "next") };
    let late = store.start_branch("try", known.as_ref(), &read_set, &next, &seed).await.unwrap();
    assert_eq!(late, CommitOutcome::Conflict { current_head: Some(newer) });
    let known = store.resolve_head("try").await.unwrap().1.token;
    let done = store.start_branch("try", known.as_ref(), &read_set, &next, &seed).await.unwrap();
    let CommitOutcome::Published(id) = done else { panic!("{done:?}") };
    assert_eq!(store.resolve_head("try").await.unwrap().0, Some(id));
}
