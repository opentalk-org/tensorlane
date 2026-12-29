//! One project from its first run to the move of its refs: all 11 critical flows on the real engine, with real
//! stores, a real worker and a real mesh between two nodes.
#[allow(dead_code, reason = "the other test binary uses the rest")]
mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use tl_core::Error;
use tl_engine::{ActorInvoke, Engine, RetryRequest, ShareRequest};
use tl_graph::Compilation;
use tl_refs::{ObjectRefs, RefKeys, RefsBackend};
use tl_run::{Eviction, GcPolicy};
use tl_tables::{EditOp, Tables, decode_cbor};
use tl_types::{Commit, FailedRunRecord, GcMode, RunStatus};

use support::nodes::{Node, pair};
use support::rig::{OPS, Rig, caller, compile, compile_with, editable, objects, soon, target};
use support::stores::{Backends, Stores, request};
use support::worker::Calls;

const SOURCE: &str = "external numbers: { key id: str, x: int }
let a = double(numbers.x)
let many = count_to(a.value)
let all = total(many.value group all)
let start = [5]
let (current, state) = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = slow(current.value)
  return (current, state)
}
";
const A: &str = "SELECT value FROM \"a.tlane:a\" ORDER BY value";
const ALL: &str = "SELECT value FROM \"a.tlane:all\"";

fn rows(values: impl IntoIterator<Item = (i64, i64)>) -> RecordBatch {
    let (ids, xs): (Vec<_>, Vec<_>) = values.into_iter().map(|(id, x)| (format!("k{id}"), x)).unzip();
    let ids: ArrayRef = Arc::new(StringArray::from(ids));
    let xs: ArrayRef = Arc::new(Int64Array::from(xs));
    RecordBatch::try_from_iter([("id", ids), ("x", xs)]).unwrap()
}

async fn edit(rig: &Rig, source: &Compilation, op: EditOp) -> String {
    rig.engine.edit(&caller(), "main", &editable(source, "numbers"), &[op]).await.unwrap()
}

async fn commit(rig: &Rig, id: &str) -> Commit {
    rig.engine.stores().tables().read_commit(0, id).await.unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn walkthrough_all_eleven_flows() {
    let (Node { rig: a, .. }, b) = pair().await;
    let source = compile(&a.engine, SOURCE);

    // 1. A cold run computes everything and moves the branch.
    let cold = soon(a.run(&source)).await;
    assert_eq!(cold.status, RunStatus::Succeeded);
    assert!(cold.dispatched_units > 0 && cold.payload_puts > 0);
    assert_eq!(a.head().await, cold.commit);

    // 2. A warm run does nothing at all, on any node.
    for node in [&a, &b.rig] {
        let warm = soon(node.run(&source)).await;
        assert_eq!((&warm.commit, warm.dispatched_units), (&cold.commit, 0));
        assert_eq!((warm.payload_gets, warm.payload_puts), (0, 0));
    }

    // 3. An edit moves the branch, and the next run repeats only the calls that it reached.
    edit(&a, &source, EditOp::Append(rows([(1, 1), (2, 2), (3, 3)]))).await;
    soon(a.run(&source)).await;
    assert_eq!((a.ints(A).await, a.ints(ALL).await), (vec![2, 4, 6], vec![3 + 10 + 21]));
    let seen = || [&a, &b.rig].map(|node| node.calls.take("double")).concat();
    seen();
    let edited = edit(&a, &source, EditOp::Upsert { key_col: "id".into(), batch: rows([(2, 5)]) }).await;
    assert_eq!(a.head().await.as_ref(), Some(&edited));
    soon(a.run(&source)).await;
    assert_eq!(seen(), [5]);
    assert_eq!(a.ints(A).await, [2, 6, 10]);

    // 4. KEEP takes the results of older code, REFRESH repeats some of them, and UNREFRESH takes that back.
    let changed = compile_with(&a.engine, SOURCE, &OPS.replace("x * 2", "x + x"));
    let kept = soon(a.submit(&changed, Some("KEEP a.tlane:a"))).await.unwrap();
    assert_eq!((kept.status, kept.dispatched_units), (RunStatus::Succeeded, 0));
    assert_eq!(commit(&a, kept.commit.as_ref().unwrap()).await.keep_map.len(), 1);
    for node in [&a, &b.rig] {
        node.calls.set("double", |x| Ok(vec![x * 3]));
    }
    soon(a.submit(&changed, Some("REFRESH a.tlane:a WHERE value = 10"))).await.unwrap();
    assert_eq!((seen(), a.ints(A).await), (vec![5], vec![2, 6, 15]));
    soon(a.submit(&changed, Some("UNREFRESH a.tlane:a"))).await.unwrap();
    assert_eq!((seen(), a.ints(A).await), (vec![], vec![2, 6, 10]));

    // 5. A failure below complete work leaves the branch alone, and a retry repeats only what failed.
    edit(&a, &source, EditOp::Append(rows([(4, 2)]))).await;
    let head = a.head().await;
    for node in [&a, &b.rig] {
        node.calls.set("count_to", |_| Err(Error::Call("not today".into())));
    }
    let failed = soon(a.run(&changed)).await;
    assert!(failed.commit.is_none() && failed.status != RunStatus::Succeeded, "{failed:?}");
    assert_eq!(a.head().await, head);
    let record = a.engine.stores().refs().get(&RefKeys::failed(&failed.run_id)).await.unwrap().body.unwrap();
    let record: FailedRunRecord = decode_cbor(&record).unwrap();
    assert_eq!(record.failed_nodes, [target(&source, "many").node]);
    assert_eq!(seen(), [2]);
    for node in [&a, &b.rig] {
        node.calls.set("count_to", |x| Ok((1..=x).collect()));
    }
    let retry = RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id: failed.run_id,
        only_errors: true,
        filter: None,
        new_run: None,
        secrets: Default::default(),
    };
    let retried = soon(a.engine.retry(retry, &changed)).await.unwrap();
    assert_eq!((retried.status, seen()), (RunStatus::Succeeded, vec![]));
    assert_eq!(a.ints(ALL).await, [3 + 55 + 21 + 21]);

    // 6. A loop stopped by itself, and each round left a checkpoint.
    let head = retried.commit.unwrap();
    let known = commit(&a, &head).await;
    let rounds = known.loop_checkpoints.values().next().unwrap();
    assert_eq!(rounds.iter().map(|round| round.stopped).collect::<Vec<_>>(), [false, false, false, true]);
    assert_eq!(a.ints("SELECT value FROM \"a.tlane:current\"").await, [20]);

    // 7. An actor continues where it was, on whatever node, and each change of the node is a new epoch.
    let call = |payload: &str| ActorInvoke {
        actor: "counter".into(),
        lifetime: "main/counter".into(),
        method: "add".into(),
        payload: payload.into(),
        secrets: Default::default(),
        checkpoint_key: None,
    };
    let first = a.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    let second = b.rig.engine.invoke_actor(&caller(), call("2")).await.unwrap();
    assert_eq!((first.seq, first.checkpoint.epoch), (1, 1));
    assert_eq!((second.seq, second.checkpoint.epoch, second.payload), (2, 2, b"7".to_vec()));

    // 8. A share shows chosen rows until it is withdrawn.
    let share = ShareRequest {
        share_id: "partner".into(),
        reference: head,
        table: "a.tlane:a".into(),
        columns: vec!["value".into()],
        filter_sql: Some("value > 5".into()),
    };
    assert_eq!(a.engine.share(&caller(), share).await.unwrap().share_id, "partner");
    let shared =
        async || a.keys().await.into_iter().filter(|key| key.starts_with("shared/")).collect::<Vec<_>>();
    let files = shared().await;
    assert!(!files.is_empty());
    assert!(a.engine.revoke_share(&caller(), "partner").await.unwrap());

    // 9. Branches move between stores, and a fetched one is read where it is.
    let partner = Rig::new();
    let known = Stores([("store://up".to_owned(), partner.dir.path().to_owned())].into());
    let refs = Arc::new(ObjectRefs::new(objects(a.dir.path())));
    let here = Rig::over(a.dir.clone(), Calls::usual(), refs, |builder| builder.remotes(Arc::new(known)));
    assert!(here.engine.push(&caller(), request(None)).await.unwrap().objects_copied > 0);
    assert_eq!(partner.ints(A).await, [2, 6, 6, 10]);
    edit(&partner, &source, EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["k1".into()] }).await;
    partner.run(&changed).await;
    assert_eq!(here.engine.fetch(&caller(), request(None)).await.unwrap().objects_copied, 0);
    let there = "SELECT value FROM \"remote:up/main\".\"a.tlane:a\" ORDER BY value";
    assert_eq!(here.ints(there).await, [6, 6, 10]);
    let pulled = here.engine.pull(&caller(), request(None)).await.unwrap();
    assert!(pulled.objects_copied > 0);
    assert_eq!(a.head().await, Some(pulled.commit));
    assert_eq!(a.ints(A).await, [6, 6, 10]);

    // 10. Collection takes what nobody needs once it is old enough, and nothing else.
    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    a.engine.gc(&caller(), GcMode::Full, false, &policy).await.unwrap();
    assert_eq!(shared().await, files, "objects of the last hour may belong to somebody");
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    for key in a.keys().await.iter().filter(|key| !key.starts_with("refs/peers/")) {
        let file = std::fs::File::options().write(true).open(a.dir.path().join("store").join(key)).unwrap();
        file.set_modified(old).unwrap();
    }
    let report = a.engine.gc(&caller(), GcMode::Full, false, &policy).await.unwrap();
    assert!(report.deleted_objects >= files.len() as u64, "{report:?}");
    assert!(shared().await.is_empty());
    assert_eq!(a.ints(A).await, [6, 6, 10]);

    // 11. Units of a lost node go to the others. Then the refs move, and the old ones take no more writes.
    edit(&a, &source, EditOp::Append(rows((10..40_010).map(|id| (id, 0))))).await;
    let mut stuck = b.rig.calls.hang("double");
    let crash = async {
        stuck.recv().await.unwrap();
        b.rig.calls.release("double");
        a.engine.handle_peer_crash("b").await.unwrap()
    };
    let (outcome, requeued) = soon(futures_util::future::join(a.run(&changed), crash)).await;
    assert_eq!(outcome.status, RunStatus::Succeeded);
    assert!(!requeued.is_empty() && requeued.iter().all(|unit| unit.attempt > 1), "{requeued:?}");
    assert_eq!(a.ints("SELECT count(*) FROM \"a.tlane:a\"").await, [40_003]);

    drop(b);
    let other = tempfile::tempdir().unwrap();
    let backends = Backends::between(objects(a.dir.path()), objects(other.path()));
    let mover =
        Rig::reopen(a.dir.clone(), Calls::default(), |builder| builder.refs_opener(Arc::new(backends)));
    let moved = mover.engine.migrate_refs(&caller(), RefsBackend::Postgres).await.unwrap();
    assert_eq!((moved.from, moved.to), (RefsBackend::Object, RefsBackend::Postgres));
    assert!(moved.refs_copied > 0 && moved.commits_mirrored > 0);
    let late = EditOp::Append(rows([(0, 0)]));
    assert!(a.engine.edit(&caller(), "main", &editable(&source, "numbers"), &[late]).await.is_err());
}
