//! Actor calls from outside.
use std::sync::Arc;

use tl_core::Error;
use tl_engine::{ActorInvoke, CheckpointKey, Engine, Feed};
use tl_refs::RefKeys;

use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller, objects};
use crate::worker::Calls;

fn call(payload: &str) -> ActorInvoke {
    ActorInvoke {
        actor: "counter".into(),
        lifetime: "main/counter".into(),
        method: "add".into(),
        payload: payload.into(),
        secrets: Default::default(),
        checkpoint_key: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_calls_advance_one_after_another_and_fence_the_old_owner() {
    let rig = Rig::new();
    let first = rig.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    assert_eq!((first.seq, first.checkpoint.epoch, first.payload), (1, 1, b"5".to_vec()));
    let calls = (0..4).map(|_| {
        let engine = rig.engine.clone();
        tokio::spawn(async move { engine.invoke_actor(&caller(), call("1")).await.unwrap().seq })
    });
    let mut seen = Vec::new();
    for call in calls.collect::<Vec<_>>() {
        seen.push(call.await.unwrap());
    }
    seen.sort_unstable();
    assert_eq!(seen, [2, 3, 4, 5]);
    // A failed call leaves no trace.
    assert!(rig.engine.invoke_actor(&caller(), call("nothing")).await.is_err());

    let other = Rig::reopen(rig.dir.clone(), Calls::default(), |builder| builder);
    let taken = other.engine.invoke_actor(&caller(), call("10")).await.unwrap();
    assert_eq!((taken.seq, taken.checkpoint.epoch, taken.payload), (6, 2, b"19".to_vec()));
    // The first process learns that it lost the actor, and may then claim it again.
    assert_eq!(rig.engine.invoke_actor(&caller(), call("1")).await.unwrap_err(), Error::PlanStale);
    let again = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((again.seq, again.checkpoint.epoch, again.payload), (7, 3, b"20".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_costs_one_ref_write_whose_answer_may_get_lost() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::default(), refs.clone(), |builder| builder);
    let key = RefKeys::actor("main/counter");
    rig.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    refs.take("");
    rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!(refs.take(&key), [Verb::Swap]);

    // The write arrived, so the call counts.
    refs.rule(|verb, _| if verb == Verb::Swap { Fault::Lose } else { Fault::None });
    let reply = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((reply.seq, reply.payload), (3, b"7".to_vec()));
    // This one never did.
    refs.rule(|verb, _| if verb == Verb::Swap { Fault::Refuse } else { Fault::None });
    assert!(rig.engine.invoke_actor(&caller(), call("1")).await.is_err());
    refs.rule(|_, _| Fault::None);
    let reply = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((reply.seq, reply.payload), (4, b"8".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_secret_gives_up_the_states_that_knew_the_old_one() {
    let rig = Rig::new();
    let keyed = |payload: &str, key: u8| ActorInvoke {
        checkpoint_key: Some(CheckpointKey::new([key; 32])),
        ..call(payload)
    };
    let first = rig.engine.invoke_actor(&caller(), keyed("5", 1)).await.unwrap();
    let second = rig.engine.invoke_actor(&caller(), keyed("1", 1)).await.unwrap();
    assert_eq!((first.payload, second.payload), (b"5".to_vec(), b"6".to_vec()));
    let changed = rig.engine.invoke_actor(&caller(), keyed("2", 2)).await.unwrap();
    assert_eq!((changed.seq, changed.checkpoint.epoch, changed.payload), (3, 2, b"2".to_vec()));
    // Another replica sees it from the stored journal alone.
    let other = Rig::reopen(rig.dir.clone(), Calls::default(), |builder| builder);
    let same = other.engine.invoke_actor(&caller(), keyed("1", 2)).await.unwrap();
    assert_eq!((same.seq, same.payload), (4, b"3".to_vec()));
    let third = Rig::reopen(rig.dir.clone(), Calls::default(), |builder| builder);
    let rotated = third.engine.invoke_actor(&caller(), keyed("7", 3)).await.unwrap();
    assert_eq!((rotated.seq, rotated.checkpoint.epoch, rotated.payload), (5, 4, b"7".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn arguments_of_an_actor_with_secrets_are_never_stored() {
    for key in [None, Some(CheckpointKey::new([1; 32]))] {
        let (rig, plain) = (Rig::new(), key.is_none());
        for payload in ["5", "271828182845"] {
            let call = ActorInvoke { checkpoint_key: key.clone(), ..call(payload) };
            rig.engine.invoke_actor(&caller(), call).await.unwrap();
        }
        let mut found = false;
        for name in rig.keys().await {
            let (data, _) = objects(rig.dir.path()).get(&name).await.unwrap().unwrap();
            found |= data.windows(12).any(|bytes| bytes == b"271828182845");
        }
        assert_eq!(found, plain);
    }
}

/// A feed of `values`, and what the actor yields to it.
fn feed(values: Vec<Result<&'static str, Error>>) -> (Feed, tokio::sync::mpsc::Receiver<Vec<u8>>) {
    let (sender, receiver) = tokio::sync::mpsc::channel(16);
    let values = values.into_iter().map(|value| value.map(|value| value.as_bytes().to_vec()));
    let yields = move |value| {
        let sender = sender.clone();
        let sent = async move { sender.send(value).await.map_err(|_| Error::Call("nobody reads".into())) };
        Box::pin(sent) as futures_util::future::BoxFuture<'static, _>
    };
    let values = Box::pin(futures_util::stream::iter(values));
    (Feed { field: "values".into(), values, yields: Box::new(yields) }, receiver)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_argument_counts_only_if_both_ends_hold() {
    let rig = Rig::new();
    let key = || Some(CheckpointKey::new([1; 32]));
    let call = |payload| ActorInvoke { checkpoint_key: key(), ..call(payload) };
    rig.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    let (values, mut yielded) = feed(vec![Ok("1"), Ok("2")]);
    let reply = rig.engine.feed_actor(&caller(), call("0"), values).await.unwrap();
    assert_eq!((reply.seq, reply.payload), (2, b"8".to_vec()));
    let seen = [yielded.recv().await, yielded.recv().await, yielded.recv().await];
    assert_eq!(seen, [Some(b"6".to_vec()), Some(b"8".to_vec()), None]);

    let (broken, _yielded) = feed(vec![Ok("1"), Err(Error::Call("no more".into()))]);
    let error = rig.engine.feed_actor(&caller(), call("0"), broken).await.unwrap_err();
    assert_eq!(error, Error::Call("no more".into()));
    let (unread, reader) = feed(vec![Ok("1")]);
    drop(reader);
    assert!(rig.engine.feed_actor(&caller(), call("0"), unread).await.is_err());
    // Another process finds the state after the last whole stream, under the same key.
    let other = Rig::reopen(rig.dir.clone(), Calls::default(), |builder| builder);
    let next = other.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((next.seq, next.payload), (3, b"9".to_vec()));
    let (values, _yielded) = feed(vec![]);
    assert_eq!(other.engine.feed_actor(&caller(), call("0"), values).await.unwrap().seq, 4);
}
