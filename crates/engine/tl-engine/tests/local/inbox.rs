//! Commits that wait in the inbox of a branch until the next writer takes them.
use bytes::Bytes;
use tl_refs::RefKeys;
use tl_storage::Storage;
use tl_tables::{Tables, encode_cbor};
use tl_types::{Commit, InboxEntry, ReadSet, RunStatus, TargetKey};

use crate::nodes::{Node, single};
use crate::rig::{compile, objects, soon, target};

const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\n";

async fn head(node: &Node) -> (String, Commit) {
    let id = node.rig.head().await.unwrap();
    let commit = node.rig.engine.stores().tables().read_commit(0, &id).await.unwrap().unwrap();
    (id, commit)
}

/// Let `peer` ask for a commit that adds a name to the current head.
async fn queue(node: &Node, peer: &str, seq: u64, inputs: &[(&TargetKey, &str)]) {
    let (parent, mut commit) = head(node).await;
    let run_id = format!("{peer}-{seq}");
    let known = commit.names.values().next().unwrap().clone();
    commit.names.insert(format!("extra {run_id}"), known);
    commit.git.run_id.clone_from(&run_id);
    commit.parent = Some(parent.clone());
    let data = Bytes::from(encode_cbor(&commit).unwrap());
    let id = tl_core::raw_hash(&data).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    node.rig.engine.stores().storage().put_commit(&id, data).await.unwrap();
    let inputs = inputs.iter().map(|(target, version)| ((*target).clone(), (*version).to_owned())).collect();
    let read_set =
        ReadSet { branch: "main".into(), expected_head: Some(parent), inputs, ..ReadSet::default() };
    let entry = InboxEntry { branch: "main".into(), peer_id: peer.into(), seq, run_id, commit: id, read_set };
    let key = RefKeys::inbox_entry("main", peer, seq);
    put(node, &key, encode_cbor(&entry).unwrap()).await;
}

async fn put(node: &Node, key: &str, data: Vec<u8>) {
    let objects = objects(node.rig.dir.path());
    objects.put_if_absent(key, data.into()).await.unwrap().unwrap();
}

/// A branch with a table, and new rows that let the next run publish.
async fn start() -> (Node, tl_graph::Compilation) {
    let node = single(|worker| worker).await;
    let source = compile(&node.rig.engine, SOURCE);
    soon(node.rig.run(&source)).await;
    node.rig.append(&target(&source, "numbers"), [1]).await;
    (node, source)
}

#[tokio::test(flavor = "multi_thread")]
async fn entries_are_folded_by_their_numbers() {
    let (node, source) = start().await;
    for seq in 1..=12 {
        queue(&node, "z", seq, &[]).await;
    }
    assert_eq!(soon(node.rig.run(&source)).await.status, RunStatus::Succeeded);
    let commit = head(&node).await.1;
    let [mark] = commit.inbox_watermarks.as_slice() else { panic!("{:?}", commit.inbox_watermarks) };
    let expected: Vec<_> = (1..=12).map(|seq| format!("z-{seq}")).collect();
    assert_eq!((mark.seq, &mark.accepted_runs), (12, &expected));
    assert!(expected.iter().all(|run| commit.names.contains_key(&format!("extra {run}"))));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_entry_that_fits_no_more_is_rejected_once() {
    let (node, source) = start().await;
    let numbers = target(&source, "numbers");
    queue(&node, "z", 1, &[(&numbers, "another version")]).await;
    queue(&node, "z", 2, &[]).await;
    soon(node.rig.run(&source)).await;
    let commit = head(&node).await.1;
    let mark = &commit.inbox_watermarks[0];
    assert_eq!((mark.seq, mark.accepted_runs.as_slice()), (2, ["z-2".to_owned()].as_slice()));
    let refs = node.rig.engine.stores().refs();
    assert!(refs.get(&RefKeys::failed("z-1")).await.unwrap().body.is_some());
    assert!(!commit.names.contains_key("extra z-1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_external_file_moves_the_watermark_too() {
    let (node, source) = start().await;
    let (parent, _) = head(&node).await;
    queue(&node, "z", 1, &[]).await;
    // The same entry again, from a run that read a file which is gone.
    let key = RefKeys::inbox_entry("main", "z", 1);
    let objects = objects(node.rig.dir.path());
    let (data, _) = objects.get(&key).await.unwrap().unwrap();
    let mut entry: InboxEntry = tl_tables::decode_cbor(&data).unwrap();
    (entry.seq, entry.read_set.expected_head) = (2, Some(parent));
    let token = tl_types::CasToken { etag: "gone".into(), provider_gen: None };
    entry.read_set.external_etags.insert("inputs/gone.parquet".into(), token);
    put(&node, &RefKeys::inbox_entry("main", "z", 2), encode_cbor(&entry).unwrap()).await;
    soon(node.rig.run(&source)).await;
    let mark = head(&node).await.1.inbox_watermarks[0].clone();
    assert_eq!((mark.seq, mark.accepted_runs), (2, vec!["z-1".to_owned()]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broken_inbox_does_not_undo_a_published_run() {
    let (node, source) = start().await;
    put(&node, &RefKeys::inbox_entry("main", "z", 1), b"nonsense".to_vec()).await;
    let run = soon(node.rig.run(&source)).await;
    assert_eq!((run.status, &run.failed_commit), (RunStatus::Succeeded, &None));
    assert_eq!(node.rig.head().await, run.commit);
    let failed = node.rig.engine.stores().refs().get(&RefKeys::failed(&run.run_id)).await.unwrap();
    assert!(failed.body.is_none(), "nothing has to be salvaged");
}
