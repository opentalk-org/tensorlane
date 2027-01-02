//! What a part of a version changes in the branch that gets it, and what it leaves alone.
use std::sync::Arc;

use bytes::Bytes;
use tl_api::TagChange;
use tl_core::{Error, raw_hash};
use tl_engine::{Engine, RunSubmission, TransferRequest};
use tl_objects::Payload;
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_tables::{EditOp, GitRef, HeadRef, Tables, decode_cbor, encode_cbor, git_pack_keys};
use tl_types::{LoopCheckpoint, ReadSet};

use super::ids::objects as files;
use super::pair;
use super::tables::{commit, knows, only, refused, wide};
use crate::faults::FaultyRefs;
use crate::rig::{Rig, caller, integers, numbers, objects, submission, target};
use crate::stores::request;
use crate::worker::Calls;

const ROWS: &str = "SELECT * FROM \"a.tlane:numbers\"";

/// The rows and the other columns of `wide` are in different results, which have to be of one version.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_never_mixes_two_versions() {
    let change = EditOp::UpsertId { rows: vec![0], batch: numbers([7]) };
    for (op, xs) in [(change, vec![7, 2, 3]), (EditOp::Append(numbers([4])), vec![1, 2, 3, 4])] {
        let (up, source, here) = wide().await;
        here.engine.pull(&caller(), request(None)).await.unwrap();
        up.engine.edit(&caller(), "main", &integers(&target(&source, "numbers")), &[op]).await.unwrap();
        up.run(&source).await;
        let before = files(&here);
        let said = "a.tlane:wide of the destination shares data";
        refused(here.engine.pull(&caller(), only(&["a.tlane:numbers"])).await, said);
        refused(here.engine.pull(&caller(), request(Some(ROWS))).await, said);
        assert_eq!(files(&here), before, "nothing was copied");
        assert_eq!(here.ints("SELECT y FROM \"a.tlane:wide\" ORDER BY _pos").await, [2, 4, 6]);

        here.engine.pull(&caller(), only(&["a.tlane:numbers", "a.tlane:wide"])).await.unwrap();
        assert_eq!(here.ints("SELECT x FROM \"a.tlane:wide\" ORDER BY _pos").await, xs);
        let doubled: Vec<_> = xs.iter().map(|x| x * 2).collect();
        assert_eq!(here.ints("SELECT y FROM \"a.tlane:wide\" ORDER BY _pos").await, doubled);
        // The same rows again change nothing for the others.
        here.engine.pull(&caller(), only(&["a.tlane:wide"])).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_loses_what_its_run_proved() {
    let (up, source, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    let (tables, a) = (here.engine.stores().tables(), target(&source, "a"));
    let (head, state) = tables.resolve_head("main").await.unwrap();
    let mut known = commit(&here, "main").await;
    let point = LoopCheckpoint { loop_node: a.node.clone(), iter: 1, outputs: [].into(), stopped: false };
    known.loop_checkpoints.insert(a.node.clone(), vec![point]);
    known.answers.insert(a.node.clone(), Default::default());
    known.parent = head.clone();
    let read_set = ReadSet { branch: "main".into(), expected_head: head, ..ReadSet::default() };
    tables.commit_cas("main", state.token.as_ref(), &read_set, &known).await.unwrap();
    let meta = tables.commit_meta(&known).await.unwrap().unwrap();
    assert!(meta.nodes.contains_key(&a.node));

    up.append(&target(&source, "numbers"), [5]).await;
    up.run(&source).await;
    here.engine.pull(&caller(), only(&["a.tlane:a"])).await.unwrap();
    let made = commit(&here, "main").await;
    let meta = tables.commit_meta(&made).await.unwrap().unwrap();
    assert!(!meta.nodes.contains_key(&a.node) && meta.computed.contains(&a.node));
    assert!(made.answers.is_empty() && made.loop_checkpoints.is_empty());
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10]);
    // Its source still has four rows here, so a run does not take those five for the answer.
    here.run(&source).await;
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_version_is_no_result_of_its_run() {
    let (up, _, here) = pair().await;
    let run = commit(&up, "main").await.git.run_id;
    let tag = TagChange::Create { run: run.clone() };
    for ask in [only(&["a.tlane:a"]), request(Some(ROWS)), only(&["a.tlane:a"])] {
        let part = here.engine.pull(&caller(), ask).await.unwrap().commit;
        assert_eq!(commit(&here, "main").await.git.run_id, run, "its code is still known");
        let tagged = here.engine.change_tag(&caller(), "v1", &part, &tag).await.unwrap_err();
        assert!(tagged.to_string().contains("is not the result of run"), "{tagged}");
        for asked in [None, Some(run.as_str())] {
            assert!(here.engine.run_info(&caller(), "main", asked).await.unwrap().is_none());
        }
    }
    // A copy of the whole version is one.
    let other = Rig::with(|builder| builder.remotes(knows(&up)));
    let whole = other.engine.pull(&caller(), request(None)).await.unwrap().commit;
    other.engine.change_tag(&caller(), "v1", &whole, &tag).await.unwrap();
    for asked in [None, Some(run.as_str())] {
        assert!(other.engine.run_info(&caller(), "main", asked).await.unwrap().is_some());
    }
}

/// `up` with a branch `dev` of a clean run.
async fn ran() -> (Rig, String) {
    let (up, source, _) = pair().await;
    let dev = RunSubmission { branch: "dev".into(), git: crate::access::clean("c0de"), ..submission(None) };
    let run = up.engine.run(dev, &source).await.unwrap().run_id;
    (up, run)
}

fn dev(ask: TransferRequest) -> TransferRequest {
    TransferRequest { branch: "dev".into(), ..ask }
}

/// The branch goes to another version and back while the data is copied.
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_that_moved_takes_no_part() {
    let (up, _) = ran().await;
    for ask in [only(&["a.tlane:a"]), request(Some(ROWS))] {
        let dir = Arc::new(tempfile::tempdir().unwrap());
        let refs = FaultyRefs::new(dir.path());
        let here =
            Rig::over(dir.clone(), Calls::usual(), refs.clone(), |builder| builder.remotes(knows(&up)));
        here.engine.pull(&caller(), dev(request(None))).await.unwrap();
        let head = here.engine.stores().tables().resolve_head("dev").await.unwrap().0;
        let other = ObjectRefs::new(objects(dir.path()));
        // The source of the run is asked for once all tables are copied.
        refs.before("refs/git/", async move {
            let key = RefKeys::head("dev");
            let before = other.get(&key).await.unwrap().body;
            let away = encode_cbor(&HeadRef { head: None, protected: false }).unwrap();
            for body in [Some(Bytes::from(away)), before] {
                set(&other, &key, body).await;
            }
        });
        let moved = here.engine.pull(&caller(), dev(ask)).await;
        assert!(matches!(moved, Err(Error::PlanStale)), "{moved:?}");
        assert!(!refs.waits());
        assert_eq!(here.engine.stores().tables().resolve_head("dev").await.unwrap().0, head);
    }
}

async fn set(refs: &dyn Refs, key: &str, body: Option<Bytes>) {
    let token = refs.get(key).await.unwrap().token;
    assert!(refs.cas(key, token.as_ref(), body).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_code_behind_a_part_is_complete() {
    let (up, run) = ran().await;
    let key = RefKeys::git(&run);
    let pack = Bytes::from_static(b"some pack");
    let hash = blake3::Hash::from_bytes(raw_hash(&pack)).to_hex().to_string();
    let named = |sha: &str, packs: &[&str]| {
        let packs = packs.iter().map(|&pack| pack.to_owned()).collect();
        Some(Bytes::from(encode_cbor(&GitRef { git_sha: sha.into(), pack_hashes: packs }).unwrap()))
    };
    let keys = git_pack_keys(&hash);
    let (theirs, from) = (objects(up.dir.path()), up.engine.stores().refs());
    for (key, data) in keys.iter().zip([pack.clone(), Bytes::from_static(b"its index")]) {
        theirs.put(key, Payload::Bytes(data)).await.unwrap();
    }
    for ask in [|| dev(only(&["a.tlane:a"])), || dev(request(Some(ROWS)))] {
        set(&**from, &key, named("c0de", &[&hash])).await;
        let here = Rig::with(|builder| builder.remotes(knows(&up)));
        let (ours, to) = (objects(here.dir.path()), here.engine.stores().refs());
        here.engine.pull(&caller(), ask()).await.unwrap();
        for lost in &keys {
            ours.delete_batch(std::slice::from_ref(lost)).await.unwrap();
            here.engine.pull(&caller(), ask()).await.unwrap();
            assert!(ours.head(lost).await.unwrap().is_some(), "{lost} is there again");
        }
        let kept: GitRef = decode_cbor(&to.get(&key).await.unwrap().body.unwrap()).unwrap();
        assert_eq!(kept.pack_hashes, std::slice::from_ref(&hash));

        let head = here.engine.stores().tables().resolve_head("dev").await.unwrap().0;
        let lost = "0".repeat(64);
        for (refs, body, said) in [
            (to, named("beef", &[&hash]), "already has another source of the run"),
            (to, named("c0de", &[]), "not in one pack"),
            (to, named("c0de", &[&hash, &hash]), "not in one pack"),
            (from, named("c0de", &[&hash, &lost]), "not in one pack"),
            (to, named("c0de", &["../x"]), "is no hash"),
            (to, named("c0de", &[&lost]), "is missing"),
            (from, named("c0de", &[]), "not in one pack"),
            (from, named("c0de", &[&lost]), "is missing"),
        ] {
            set(&**to, &key, None).await;
            set(&**from, &key, named("c0de", &[&hash])).await;
            set(&**refs, &key, body).await;
            refused(here.engine.pull(&caller(), ask()).await, said);
            assert_eq!(here.engine.stores().tables().resolve_head("dev").await.unwrap().0, head, "{said}");
        }
    }
}
